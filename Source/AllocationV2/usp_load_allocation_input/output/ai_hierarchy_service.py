"""
ai_hierarchy_service.py

Entity hierarchy construction and lower tier fund resolution for uspLoadAllocationInput.

Builds the recursive entity hierarchy (WHILE loop → iterative join),
PE investments, lower tier funds, and workflow resolution.

SQL lines: 845-1050, 1740-1880, 2200-2400
"""

import logging
import time

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, StructField, StructType

from Common_V2.core.helpers import log_section, log_timing, read_table

logger = logging.getLogger(__name__)


def build_entity_hierarchy(spark: SparkSession, cfg: dict) -> DataFrame:
    """Build recursive entity hierarchy via iterative join.

    Converts WHILE loop (L2250-2305) to iterative DataFrame join
    until no new rows are discovered. Then adds PE investments.

    SQL lines: 2200-2380
    Returns: DataFrame[UpperTierEntityID, LowerTierEntityID, ImmediateLowerTierID]
    """
    log_section("build_entity_hierarchy")
    t0 = time.time()
    entity_id = cfg["entity_id"]
    client_id = cfg["client_id"]
    tax_period_id = cfg["tax_period_id"]
    cfg["phase_id"]

    # Collect entity relationships (small table — typically <1000 rows per client)
    all_rels = (
        read_table(spark, "EntityRelationship", cfg)
        .filter((F.col("ClientID") == client_id) & (F.col("TaxPeriodID") == tax_period_id))
        .select("UpperTierEntityID", "LowerTierEntityID")
        .collect()
    )

    # Build adjacency list for BFS
    children_map = {}
    for r in all_rels:
        parent = r["UpperTierEntityID"]
        child = r["LowerTierEntityID"]
        children_map.setdefault(parent, []).append(child)

    hierarchy_rows = set()
    # Level 1: direct children
    frontier = children_map.get(entity_id, [])
    for child in frontier:
        hierarchy_rows.add((entity_id, child, child))

    # Expand: for each known (Upper, Lower, Immediate) triple, find Lower's children
    # and propagate ImmediateLowerTierID from the path root
    current_triples = [(entity_id, child, child) for child in frontier]
    while True:
        new_triples = []
        for _upper, leaf, immediate in current_triples:
            for grandchild in children_map.get(leaf, []):
                triple = (leaf, grandchild, immediate)
                if triple not in hierarchy_rows:
                    hierarchy_rows.add(triple)
                    new_triples.append(triple)
        if not new_triples:
            break
        current_triples = new_triples

    hierarchy_rows_list = list(hierarchy_rows)

    if hierarchy_rows_list:
        _schema = StructType([
            StructField("UpperTierEntityID", IntegerType(), True),
            StructField("LowerTierEntityID", IntegerType(), True),
            StructField("ImmediateLowerTierID", IntegerType(), True),
        ])
        hierarchy_df = spark.createDataFrame(hierarchy_rows_list, schema=_schema)
    else:
        _schema = StructType([
            StructField("UpperTierEntityID", IntegerType(), True),
            StructField("LowerTierEntityID", IntegerType(), True),
            StructField("ImmediateLowerTierID", IntegerType(), True),
        ])
        hierarchy_df = spark.createDataFrame([], schema=_schema)

    # Register as a temp view so downstream sections (e.g. Part V/VII domestic
    # traversal, C6) can read the recursive #EntityHierarchy directly.
    hierarchy_df.createOrReplaceTempView(f"_entity_hierarchy_{cfg['run_id']}")

    log_timing("build_entity_hierarchy", t0)
    return hierarchy_df


def build_all_lower_domestic_entities(spark: SparkSession, cfg: dict) -> DataFrame:
    """Port of dbo.udfGetAllLowerDomesticEntities(@EntityID, @ClientID, @TaxPeriodID).

    Walks EntityRelationship downwards from the local entity (WHILE loop -> driver-side
    BFS, as in build_entity_hierarchy). A lower-tier entity qualifies when its
    FundOrInvestmentID is the 'Fund' EntityTypeID and udfIsForeignEntity = 0
    (IsForeign, or Disregarded Entity tax class, makes it foreign). The walk only
    continues through qualifying entities; the starting entity is not included.
    Returns: DataFrame[EntityID, DisplayName]
    """
    entity_id = cfg["entity_id"]
    client_id = cfg["client_id"]
    tax_period_id = cfg["tax_period_id"]
    schema = "EntityID int, DisplayName string"

    fund_rows = (
        read_table(spark, "ENU_EntityType", cfg)
        .filter(
            (F.col("ClientID") == client_id)
            & (F.col("TaxPeriodID") == tax_period_id)
            & (F.lower(F.rtrim(F.col("EntityTypeName"))) == "fund")
        )
        .select("EntityTypeID")
        .collect()
    )
    if not fund_rows:
        return spark.createDataFrame([], schema)
    fund_type_id = fund_rows[-1]["EntityTypeID"]

    tax_class_df = read_table(spark, "ENU_TaxClass", cfg).select("TaxClassID", "TaxClassName")
    qualifying_df = (
        read_table(spark, "Entity", cfg)
        .alias("E")
        .join(tax_class_df.alias("T"), F.col("E.TaxClassID") == F.col("T.TaxClassID"), "left")
        .groupBy(
            F.col("E.EntityID").alias("EntityID"),
            F.col("E.DisplayName").alias("DisplayName"),
            F.col("E.FundOrInvestmentID").alias("FundOrInvestmentID"),
        )
        .agg(
            F.max(
                F.when(
                    (F.coalesce(F.col("E.IsForeign"), F.lit(False)) == F.lit(True))
                    | (
                        (F.coalesce(F.col("E.IsForeign"), F.lit(False)) == F.lit(False))
                        & (
                            F.lower(F.rtrim(F.coalesce(F.col("T.TaxClassName"), F.lit(""))))
                            == "disregarded entity"
                        )
                    ),
                    1,
                ).otherwise(0)
            ).alias("_foreign_flag")
        )
        .filter((F.col("FundOrInvestmentID") == fund_type_id) & (F.col("_foreign_flag") == 0))
        .select("EntityID", "DisplayName")
    )
    qualifying = {r["EntityID"]: r["DisplayName"] for r in qualifying_df.collect()}

    rels = (
        read_table(spark, "EntityRelationship", cfg)
        .filter((F.col("ClientID") == client_id) & (F.col("TaxPeriodID") == tax_period_id))
        .select("UpperTierEntityID", "LowerTierEntityID")
        .collect()
    )
    children_map = {}
    for r in rels:
        if r["LowerTierEntityID"] in qualifying:
            children_map.setdefault(r["UpperTierEntityID"], set()).add(r["LowerTierEntityID"])

    found = set(children_map.get(entity_id, set()))
    frontier = set(found)
    while frontier:
        nxt = set()
        for parent in frontier:
            for child in children_map.get(parent, set()):
                if child not in found:
                    found.add(child)
                    nxt.add(child)
        frontier = nxt
    return spark.createDataFrame([(e, qualifying[e]) for e in sorted(found)], schema)


def build_lower_tier_funds(spark: SparkSession, cfg: dict) -> DataFrame:
    """Load lower tier funds with IsForeign and IsPficCfcQfcEntity flags.

    SQL lines: 1832-1880
    Returns: DataFrame[EntityID, PartnerNumber, RunID, IsForeign, IsPficCfcQfcEntity]

    NOTE: The temp view _lower_tier_funds_{run_id} is pre-registered in
    register_shared_views for use in write_form_flowups. This function
    returns the same data as a DataFrame for use in validations.
    """
    log_section("build_lower_tier_funds")
    t0 = time.time()
    run_id = cfg["run_id"]

    lower_tier_df = spark.table(f"_lower_tier_funds_{run_id}")

    log_timing("build_lower_tier_funds", t0)
    return lower_tier_df


def build_workflows(spark: SparkSession, cfg: dict):
    """Load K1, Adjustment, and AtRisk workflows from AllocationInputWorkflow.

    SQL lines: 1740-1810
    Returns dict with k1_workflow_df, adjustment_workflow_df, at_risk_workflow_df
    """
    log_section("build_workflows")
    t0 = time.time()
    cfg["run_id"]
    client_id = cfg["client_id"]
    is_international = cfg.get("is_k1_input_international", False)
    cfg.get("disable_adjustments_allocations", "U")

    aiw_df = spark.table("_aiw")

    if is_international:
        k1_base = (
            aiw_df
            .filter(F.coalesce(F.col("K1WorkflowID"), F.lit(0)) != 0)
            .select(F.col("EntityID"), F.col("K1WorkflowID").alias("WorkflowID"))
            .unionByName(
                aiw_df.filter(F.coalesce(F.col("K1InternationalWorkflowID"), F.lit(0)) != 0).select(
                    F.col("EntityID"), F.col("K1InternationalWorkflowID").alias("WorkflowID")
                )
            )
        )
    else:
        k1_base = aiw_df.filter(F.coalesce(F.col("K1WorkflowID"), F.lit(0)) != 0).select(
            F.col("EntityID"), F.col("K1WorkflowID").alias("WorkflowID")
        )

    # (
    #    k1_base.select(F.col("EntityID"), F.col("WorkflowID")).distinct()
    #    .createOrReplaceTempView(f"_k1_workflow_{run_id}")
    # )

    # Set IsForeign flag on K1 workflow entities
    entity_df = read_table(spark, "Entity", cfg)
    tax_class_df = read_table(spark, "ENU_TaxClass", cfg)
    k1_workflow_df = (
        k1_base
        .alias("W")
        .join(entity_df.alias("E"), F.col("E.EntityID") == F.col("W.EntityID"), "inner")
        .join(tax_class_df.alias("T"), F.col("E.TaxClassID") == F.col("T.TaxClassID"), "left")
        .select(
            F.col("W.EntityID"),
            F.col("W.WorkflowID"),
            F
            .when(
                (
                    (F.col("E.ClientID") == client_id)
                    & (F.coalesce(F.col("E.IsForeign"), F.lit(False)) == F.lit(True))
                )
                | (
                    (F.coalesce(F.col("E.IsForeign"), F.lit(False)) == F.lit(False))
                    & (
                        F.lower(F.coalesce(F.col("T.TaxClassName"), F.lit("")))
                        == "disregarded entity"
                    )
                ),
                F.lit(True),
            )
            .otherwise(F.lit(False))
            .alias("IsForeign"),
        )
    )

    # AtRisk Workflow
    at_risk_workflow_df = aiw_df.filter(
        F.coalesce(F.col("ImportAtRiskWorkflowID"), F.lit(0)) != 0
    ).select(F.col("EntityID"), F.col("ImportAtRiskWorkflowID").alias("WorkflowID"))

    log_timing("build_workflows", t0)
    return k1_workflow_df, at_risk_workflow_df
