"""
state_allocation.py

Converted from: dbo.uspGetFinalEffectivePercentage.sql
Mode 3 state allocation: state book effective, state underlyings,
state input lines, state amounts, state non-dated/dated entities.
Conversion date: 2026-05-04

SQL lines: 5706-6210
"""

import logging
import time

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession, Window

from Common_V2.core.checkpoint import DELTA_CHECKPOINT_MODE, checkpoint

logger = logging.getLogger(__name__)


def _tbl(spark: SparkSession, name: str, cfg: dict) -> DataFrame:
    return spark.table(f"{cfg['catalog']}.{cfg['schema']}.{name}")


def _log_timing(name, start):
    logger.info(f"[TIMING] {name}: {time.time() - start:.1f}s")


def _match_key(col):
    return F.when(F.coalesce(col, F.lit("")) == "", F.lit("-1")).otherwise(col)


def _b_gated_match(b_col, other_col):
    """SQL pattern:
        CASE WHEN ISNULL(B.X,'')='' THEN '-1' ELSE B.X     END =
        CASE WHEN ISNULL(B.X,'')='' THEN '-1' ELSE other.X END
    Both sides gate on B's emptiness, so an empty/NULL B makes it trivially
    true; otherwise it is a plain equality.
    """
    b_empty = F.coalesce(b_col, F.lit("")) == ""
    return F.when(b_empty, F.lit("-1")).otherwise(b_col) == F.when(b_empty, F.lit("-1")).otherwise(
        other_col
    )


# ---------------------------------------------------------------------------
# build_state_allocation_input
# SQL lines: 5706-5950
# Row count: POSSIBLY-EMPTY (mode 3 only)
# ---------------------------------------------------------------------------
def build_state_allocation_input(
    spark: SparkSession,
    cfg: dict,
    underlying_mod: DataFrame,
    sm_input: DataFrame,
    cost_pct_snapshot: DataFrame,
    all_underlyings: DataFrame,
    map_dar: DataFrame,
    dar_setup: DataFrame,
    entity_partners: DataFrame,
    collapse_state_passes: bool = False,
    batch_state_workflow_lookup: bool = False,
) -> tuple:
    """Mode 3 state allocation: build state book effective, state underlyings,
    state entity amounts, and state input lines.

    Only runs when mode 3 data exists (sm_input is not empty).

    Returns: (updated_all_underlyings, state_input_lines, updated_final_amounts)
    """
    t0 = time.time()
    logger.info("[SECTION] build_state_allocation_input")

    entity_id = cfg["entity_id"]
    client_id = cfg["client_id"]
    tax_period_id = cfg["tax_period_id"]
    is_car = cfg.get("is_custom_allocation_rule_enabled", "U") == "C"
    override_flag = cfg.get("override_indirect_lookthrough_asset_class", "")
    cost_alloc_type_id = cfg["cost_allocation_type_id"]
    k1_lt_id = cfg["k1_line_type_id"]
    entity_ut = cfg.get("entity_underlying_type_id")
    book_alloc_type_id = cfg.get("book_allocation_type_id")
    offset_alloc_type_id = cfg.get("offset_allocation_type_id")
    dar_tid = cfg.get("default_alloc_rule_transaction_id")
    gdar_tid = cfg.get("global_default_alloc_rule_transaction_id")
    valid_tids = [t for t in [dar_tid, gdar_tid] if t is not None]

    enu_ut = F.broadcast(_tbl(spark, "ENU_UnderlyingType", cfg))

    # --- SM_TempBookEffective: Load from SM_StateLineAllocationRule_Snapshot ---
    # Get state allocation workflow.  outputV2 resolves the event, workflow
    # threshold, excluded statuses, and approved workflow in one Spark action.
    # The production-compatible branch retains the original scalar sequence.
    phase_id = cfg.get("phase_id")
    sm_workflow_id = 0
    if batch_state_workflow_lookup:
        event_meta = (
            _tbl(spark, "ENU_Event", cfg)
            .filter(F.col("EventName") == "Import_StateAllocationRule")
            .select(F.col("EventTypeID").alias("_event_type_id"))
            .limit(1)
            .agg(F.first("_event_type_id").alias("_event_type_id"))
        )
        workflow_step_meta = (
            _tbl(spark, "WorkFlowChain", cfg)
            .filter(
                (F.col("ClientID") == client_id)
                & (F.col("TaxPeriodID") == tax_period_id)
                & (F.col("IncludeInCalc") == F.lit(True))
            )
            .select(F.col("WorkflowStatusID").alias("_include_in_calc_step"))
            .limit(1)
            .agg(F.first("_include_in_calc_step").alias("_include_in_calc_step"))
        )
        workflow_meta = event_meta.crossJoin(workflow_step_meta).alias("M")
        excluded_statuses = (
            _tbl(spark, "WORKFLOWSTATUS", cfg)
            .filter(F.col("EnumerationName").isin(["Rejected", "Err_Critical", "Err_NonCritical"]))
            .select(F.col("StatusID").alias("_excluded_status_id"))
            .distinct()
        )
        allowed_transactions = (
            _tbl(spark, "TransactionLog", cfg)
            .alias("TL")
            .join(
                F.broadcast(excluded_statuses).alias("EX"),
                F.col("TL.StatusID") == F.col("EX._excluded_status_id"),
                "left_anti",
            )
        )
        workflow_candidates = (
            _tbl(spark, "WorkFlow", cfg)
            .alias("WF")
            .join(
                allowed_transactions.alias("TL"),
                (F.col("TL.TransactionID") == F.col("WF.TransactionID"))
                & (F.col("TL.PhaseID") == F.col("WF.PhaseID")),
            )
            .select(
                F.col("TL.EventTypeID").alias("EventTypeID"),
                F.col("TL.ClientID").alias("ClientID"),
                F.col("TL.TaxPeriodID").alias("TaxPeriodID"),
                F.col("TL.EntityID").alias("EntityID"),
                F.col("TL.StatusID").alias("StatusID"),
                F.col("TL.PhaseID").alias("PhaseID"),
                F.col("WF.WorkflowID").alias("WorkflowID"),
            )
        )
        workflow_row = (
            workflow_meta
            .join(
                workflow_candidates.alias("X"),
                (F.col("X.EventTypeID") == F.col("M._event_type_id"))
                & (F.col("X.ClientID") == client_id)
                & (F.col("X.TaxPeriodID") == tax_period_id)
                & (F.col("X.EntityID") == entity_id)
                & (F.col("X.StatusID") >= F.col("M._include_in_calc_step"))
                & (F.col("X.PhaseID") == phase_id),
                "left",
            )
            .agg(
                F.first("M._event_type_id").alias("_event_type_id"),
                F.max("X.WorkflowID").alias("_workflow_id"),
            )
            .first()
        )
        sm_event_type_id = workflow_row["_event_type_id"]
        if workflow_row["_workflow_id"] is not None:
            sm_workflow_id = workflow_row["_workflow_id"]
    else:
        sm_event_row = (
            _tbl(spark, "ENU_Event", cfg)
            .filter(F.col("EventName") == "Import_StateAllocationRule")
            .select("EventTypeID")
            .first()
        )
        sm_event_type_id = sm_event_row["EventTypeID"] if sm_event_row else None

    if sm_event_type_id is None:
        logger.warning("Import_StateAllocationRule event not found — skipping state allocation")
        return all_underlyings, None, None

    if not batch_state_workflow_lookup:
        # Inline udfGetApprovedWorkflow for state event. EventTypeID,
        # EntityID, and StatusID are on TransactionLog, not WorkFlow.
        wfc_row = (
            _tbl(spark, "WorkFlowChain", cfg)
            .filter(
                (F.col("ClientID") == client_id)
                & (F.col("TaxPeriodID") == tax_period_id)
                & (F.col("IncludeInCalc") == F.lit(True))
            )
            .select("WorkflowStatusID")
            .first()
        )
        include_in_calc_step = wfc_row["WorkflowStatusID"] if wfc_row else None

        if include_in_calc_step is not None:
            excl_ids = (
                _tbl(spark, "WORKFLOWSTATUS", cfg)
                .filter(
                    F.col("EnumerationName").isin(["Rejected", "Err_Critical", "Err_NonCritical"])
                )
                .select("StatusID")
            )
            excl_list = [r["StatusID"] for r in excl_ids.collect()]

            wf_tl = (
                _tbl(spark, "WorkFlow", cfg)
                .alias("WF")
                .join(
                    _tbl(spark, "TransactionLog", cfg).alias("TL"),
                    (F.col("TL.TransactionID") == F.col("WF.TransactionID"))
                    & (F.col("TL.EventTypeID") == sm_event_type_id)
                    & (F.col("TL.PhaseID") == F.col("WF.PhaseID")),
                )
                .filter(
                    (F.col("TL.ClientID") == client_id)
                    & (F.col("TL.TaxPeriodID") == tax_period_id)
                    & (F.col("TL.EntityID") == entity_id)
                    & (F.col("TL.StatusID") >= include_in_calc_step)
                    & (F.col("TL.PhaseID") == phase_id)
                    & (~F.col("TL.StatusID").isin(excl_list))
                )
            )
            wf_row = wf_tl.agg(F.max("WF.WorkflowID").alias("max_wf")).first()
            if wf_row and wf_row["max_wf"] is not None:
                sm_workflow_id = wf_row["max_wf"]

    # PBI 65818 / Bug 389974 (SQL D2934-D2939): #SM_TempBookEffective gained
    # IsExcludefromTransfer and LineTypeID. LineTypeID is the snapshot's own
    # SourceID, and the snapshot is now inner-joined to ENU_LineType on that
    # SourceID (dropping rows whose SourceID is not a known line type).
    _sm_snapshot = _tbl(spark, "SM_StateLineAllocationRule_Snapshot", cfg)

    # SQL D2936: ISNULL(IsExcludefromTransfer, 0)
    _ss_excl = F.coalesce(F.col("SS.IsExcludefromTransfer"), F.lit(False))

    enu_lt = F.broadcast(_tbl(spark, "ENU_LineType", cfg))

    sm_book_eff = (
        _sm_snapshot
        .alias("SS")
        .join(
            enu_lt.alias("EL0"),
            F.col("EL0.LineTypeID") == F.col("SS.SourceID"),
        )
        .filter(
            (F.col("SS.WorkflowID") == sm_workflow_id)
            & (F.col("SS.ClientID") == client_id)
            & (F.col("SS.TaxPeriodID") == tax_period_id)
        )
        .select(
            F.col("SS.UnderlyingEntityID"),
            F.col("SS.StateLineID"),
            F.col("SS.StateID"),
            F.col("SS.AllocationTypeID"),
            F.col("SS.AdjustmentAllocationTypeID"),
            F.col("SS.TrackingKey"),
            F.col("SS.Tag"),
            _ss_excl.cast("boolean").alias("IsExcludefromTransfer"),
            F.col("SS.SourceID").alias("LineTypeID"),
        )
    )

    # Update AdjustmentAllocationTypeID where it equals Book or Offset
    book_offset_ids = [i for i in [book_alloc_type_id, offset_alloc_type_id] if i is not None]
    if book_offset_ids:
        sm_book_eff = sm_book_eff.withColumn(
            "AdjustmentAllocationTypeID",
            F.when(
                F.col("AdjustmentAllocationTypeID").isin(book_offset_ids),
                F.col("AllocationTypeID"),
            ).otherwise(F.col("AdjustmentAllocationTypeID")),
        )

    # OPT (lessons_learned 2.2 / 3.2): #SM_TempBookEffective is consumed
    # 7x under CAR -- state_ordered, state_base_pct, sm_entity_amounts, and
    # input-line passes 1-4 -- and 4x otherwise (passes 1-4). PBI 65818 raised
    # it from 4 to 7 by adding the CAR joins. Its own lineage is a filtered
    # snapshot read joined to ENU_LineType plus a withColumn, so leaving it
    # uncheckpointed re-runs that scan once per consumer.
    #
    # Delta checkpoint via Common_V2.core.checkpoint (house standard), which is
    # also what lessons_learned 1.1 prescribes for 3+ downstream consumers.
    # 1.2 pre-flight: the .select() above resolves every SS.* / EL0.* alias into
    # plain column names and the write/read round-trip returns a fresh
    # spark.table() schema, so no dot-qualified ref survives the checkpoint;
    # downstream code applies .alias("B") AFTER it.
    # Registers the temp table in cfg["_checkpoint_tables"], which the
    # orchestrator's _drop_checkpoints finally-block already cleans up.
    sm_book_eff = checkpoint(spark, sm_book_eff, "sm_book_eff", cfg)

    # --- StatesMapDefaultAllocRuleToLineItem ---
    # From map_dar filtered for 'State Input' line type, replacing SourceID with K1LineTypeID
    state_map_dar = (
        map_dar
        .alias("M")
        .join(enu_lt.alias("EL"), F.col("EL.LineTypeID") == F.col("M.SourceID"))
        .filter(
            (F.col("M.TransactionID").isin(valid_tids)) & (F.col("EL.LineType") == "State Input")
        )
        .select(
            F.lit(k1_lt_id).cast("int").alias("SourceID"),
            F.col("M.StateID"),
            F.col("M.SelectedMappingID"),
            F.col("M.RuleID"),
            F.col("M.ExcludeFromTransfers"),
        )
    )

    # --- Tracking key match helper ---
    def _tracking_match(
        ai_entity_col, ai_underlying_col, ai_tracking_col, l_tracking_col, u_type_col
    ):
        direct = (
            (ai_underlying_col == entity_id)
            | ((ai_entity_col == entity_id) & (u_type_col != "ASSET CLASS"))
            | ((F.lit(override_flag) != "C") & (u_type_col == "ASSET CLASS"))
        )
        ai_side = F.when(direct, F.lit("-1")).otherwise(
            F.concat(F.lit("%"), ai_tracking_col, F.lit("%"))
        )
        l_side = F.when(direct, F.lit("-1")).otherwise(
            F.concat(F.lit("~"), l_tracking_col, F.lit("~"))
        )
        return l_side.like(ai_side)

    # --- State underlyings ordered ---
    if is_car:
        # PBI 65818 + PBI 65814 (SQL D2954-D3012). The CAR state path is now
        # rule-aware in the same way the federal path is:
        #   - LEFT JOIN #SM_TempBookEffective supplies the adjusted rule and
        #     the IsExcludefromTransfer flag (previously hardcoded 0)
        #   - AllocationBy comes from ENU_AllocationBy via AI.AllocationByID
        #     (previously hardcoded 'PERCENT')
        #   - the rank partition gains L.LineTypeID and AI.AllocationByID
        amount_alloc_by_id = cfg.get("amount_allocation_by_id")
        enu_alloc_by = F.broadcast(_tbl(spark, "ENU_AllocationBy", cfg))

        _sm_be_join = (
            (F.col("L.EntityID") == F.col("B.UnderlyingEntityID"))
            & (F.col("L.StateID") == F.col("B.StateID"))
            & (F.col("L.StateLineID") == F.col("B.StateLineID"))
            & (F.col("L.LineTypeID") == F.col("B.LineTypeID"))
            & _b_gated_match(F.col("B.TrackingKey"), F.col("L.TrackingKey"))
            & _b_gated_match(F.col("B.Tag"), F.col("L.Tag"))
        )

        state_ordered = (
            underlying_mod
            .alias("AI")
            .join(enu_ut.alias("U"), F.col("AI.UnderlyingType") == F.col("U.UnderlyingTypeID"))
            .join(
                enu_alloc_by.alias("EAB"),
                F.col("EAB.AllocationByID") == F.col("AI.AllocationByID"),
            )
            .join(
                sm_input.alias("L"),
                (F.col("L.EntityID") == F.col("AI.UnderlyingEntityID"))
                & (
                    _tracking_match(
                        F.col("AI.EntityID"),
                        F.col("AI.UnderlyingEntityID"),
                        F.col("AI.TrackingKey"),
                        F.col("L.TrackingKey"),
                        F.col("U.UnderlyingType"),
                    )
                ),
            )
            .join(sm_book_eff.alias("B"), _sm_be_join, "left")
            .filter(
                F.coalesce(
                    F.col("B.AdjustmentAllocationTypeID"), F.lit(cost_alloc_type_id).cast("int")
                )
                == F.col("AI.AllocationTypeID")
            )
            .select(
                F.col("AI.UnderlyingType").alias("Underlyingtype"),
                F.col("AI.UnderlyingEntityID").alias("UnderlyingEntityId"),
                F.col("AI.EntityID").alias("EntityId"),
                F.col("L.TrackingKey"),
                F.col("AI.TrackingKey").alias("TrackingMatch"),
                F.coalesce(
                    F.col("B.AdjustmentAllocationTypeID"),
                    F.col("AI.AllocationTypeID"),
                ).alias("AllocationTypeId"),
                F.col("L.StateLineID"),
                F
                .row_number()
                .over(
                    Window.partitionBy(
                        F.col("AI.UnderlyingEntityID"),
                        F.col("L.TrackingKey"),
                        F.col("L.StateLineID"),
                        F.col("L.StateID"),
                        F.col("AI.AllocationTypeID"),
                        F.col("L.LineTypeID"),
                        F.col("AI.AllocationByID"),
                    ).orderBy(
                        F.col("AI.HLevel"),
                        F.col("U.DisplayOrder"),
                        F.col("AI.TrackingKey"),
                    )
                )
                .alias("RankForUnderlyingPickup"),
                F.col("L.LineTypeID"),
                F.col("EAB.AllocationBy"),
                F.col("L.StateID"),
                F.coalesce(F.col("B.IsExcludefromTransfer"), F.lit(False)).alias(
                    "IsExcludefromTransfer"
                ),
            )
            .distinct()
        )

        # PBI 65814 companion insert (SQL D2985-D3012) — the state mirror of
        # the federal base-Percent-rule pass. Picks B.AllocationTypeid (the
        # base rule) for underlyings that also carry an Amount rule, so an
        # Amount rule and a Percent rule can both rank 1.
        state_base_pct = (
            underlying_mod
            .alias("AI")
            .join(enu_ut.alias("U"), F.col("AI.UnderlyingType") == F.col("U.UnderlyingTypeID"))
            .join(
                enu_alloc_by.alias("EAB"),
                F.col("EAB.AllocationByID") == F.col("AI.AllocationByID"),
            )
            .join(
                sm_input.alias("L"),
                (F.col("L.EntityID") == F.col("AI.UnderlyingEntityID"))
                & (
                    _tracking_match(
                        F.col("AI.EntityID"),
                        F.col("AI.UnderlyingEntityID"),
                        F.col("AI.TrackingKey"),
                        F.col("L.TrackingKey"),
                        F.col("U.UnderlyingType"),
                    )
                ),
            )
            .join(sm_book_eff.alias("B"), _sm_be_join)
            # Bug 406320: the base rule is only picked when it is itself a
            # Percent rule (AND EAB.AllocationBy = 'PERCENT').
            .filter(
                (F.col("B.AllocationTypeID") == F.col("AI.AllocationTypeID"))
                & (F.col("EAB.AllocationBy") == "PERCENT")
            )
            .join(
                underlying_mod
                .select(
                    F.col("UnderlyingEntityID").alias("M2_UnderlyingEntityID"),
                    F.col("AllocationTypeID").alias("M2_AllocationTypeID"),
                    F.col("AllocationByID").alias("M2_AllocationByID"),
                )
                .distinct()
                .alias("M2"),
                (F.col("M2.M2_UnderlyingEntityID") == F.col("AI.UnderlyingEntityID"))
                & (F.col("M2.M2_AllocationTypeID") == F.col("B.AdjustmentAllocationTypeID"))
                & (F.col("M2.M2_AllocationByID") == F.lit(amount_alloc_by_id).cast("int")),
                "left_semi",
            )
            .select(
                F.col("AI.UnderlyingType").alias("Underlyingtype"),
                F.col("AI.UnderlyingEntityID").alias("UnderlyingEntityId"),
                F.col("AI.EntityID").alias("EntityId"),
                F.col("L.TrackingKey"),
                F.col("AI.TrackingKey").alias("TrackingMatch"),
                F.col("AI.AllocationTypeID").alias("AllocationTypeId"),
                F.col("L.StateLineID"),
                F
                .row_number()
                .over(
                    Window.partitionBy(
                        F.col("AI.UnderlyingEntityID"),
                        F.col("L.TrackingKey"),
                        F.col("L.LineTypeID"),
                        F.col("L.StateLineID"),
                        F.col("L.StateID"),
                        F.col("AI.AllocationTypeID"),
                        F.col("AI.AllocationByID"),
                    ).orderBy(
                        F.col("AI.HLevel"),
                        F.col("U.DisplayOrder"),
                        F.col("AI.TrackingKey"),
                    )
                )
                .alias("RankForUnderlyingPickup"),
                F.col("L.LineTypeID"),
                F.col("EAB.AllocationBy"),
                F.col("L.StateID"),
                F.coalesce(F.col("B.IsExcludefromTransfer"), F.lit(False)).alias(
                    "IsExcludefromTransfer"
                ),
            )
        )

        state_ordered = state_ordered.unionByName(state_base_pct, allowMissingColumns=True)
    else:
        # DAR path
        state_ordered = (
            underlying_mod
            .alias("AI")
            .join(enu_ut.alias("U"), F.col("AI.UnderlyingType") == F.col("U.UnderlyingTypeID"))
            .join(
                sm_input.alias("L"),
                (F.col("L.EntityID") == F.col("AI.UnderlyingEntityID"))
                & (
                    _tracking_match(
                        F.col("AI.EntityID"),
                        F.col("AI.UnderlyingEntityID"),
                        F.col("AI.TrackingKey"),
                        F.col("L.TrackingKey"),
                        F.col("U.UnderlyingType"),
                    )
                ),
            )
            .join(
                state_map_dar.alias("M"),
                (
                    F.when(F.col("M.StateID") == -1, F.lit(1)).otherwise(F.col("M.StateID"))
                    == F.when(F.col("M.StateID") == -1, F.lit(1)).otherwise(F.col("L.StateID"))
                )
                & (
                    F.when(F.col("M.SelectedMappingID") == -1, F.lit(1)).otherwise(
                        F.col("L.StateLineID")
                    )
                    == F.when(F.col("M.SelectedMappingID") == -1, F.lit(1)).otherwise(
                        F.col("M.SelectedMappingID")
                    )
                )
                & (F.col("M.RuleID") == F.col("AI.AllocationTypeID"))
                & (F.col("M.SourceID") == F.col("L.LineTypeID")),
            )
            .join(
                dar_setup.alias("D"),
                (F.col("D.RuleID") == F.col("AI.AllocationTypeID"))
                & (F.col("AI.UnderlyingType") == F.col("D.UnderlyingTypeID")),
            )
            .join(
                F.broadcast(_tbl(spark, "ENU_RuleType", cfg)).alias("R"),
                F.col("D.RuleTypeID") == F.col("R.RuleTypeID"),
            )
            .join(
                F.broadcast(_tbl(spark, "ENU_AllocationBy", cfg)).alias("EA"),
                F.col("D.AllocationByID") == F.col("EA.AllocationByID"),
            )
            .filter(F.col("D.TransactionID").isin(valid_tids))
            .select(
                F.col("AI.UnderlyingType").alias("Underlyingtype"),
                F.col("AI.UnderlyingEntityID").alias("UnderlyingEntityId"),
                F.col("AI.EntityID").alias("EntityId"),
                F.col("L.TrackingKey"),
                F.col("AI.TrackingKey").alias("TrackingMatch"),
                F.col("AI.AllocationTypeID").alias("AllocationTypeId"),
                F.col("L.StateLineID"),
                F
                .row_number()
                .over(
                    Window.partitionBy(
                        F.col("AI.UnderlyingEntityID"),
                        F.col("L.TrackingKey"),
                        F.col("L.StateLineID"),
                        F.col("L.StateID"),
                        F.col("EA.DisplayOrder"),
                    ).orderBy(
                        F.col("AI.HLevel"),
                        F.col("R.DisplayOrder").desc(),
                        F.col("U.DisplayOrder"),
                        F.col("M.SelectedMappingID").desc(),
                        F.col("EA.DisplayOrder"),
                        F.col("AI.TrackingKey"),
                    )
                )
                .alias("RankForUnderlyingPickup"),
                F.col("L.LineTypeID"),
                F.col("EA.AllocationBy"),
                F.col("L.StateID"),
                F.col("M.ExcludeFromTransfers").cast("boolean").alias("IsExcludefromTransfer"),
            )
        )

    # Take rank 1 and append to all_underlyings
    state_rank1 = state_ordered.filter(F.col("RankForUnderlyingPickup") == F.lit(1))

    state_for_union = state_rank1.select(
        "Underlyingtype",
        "UnderlyingEntityId",
        "EntityId",
        "TrackingKey",
        "TrackingMatch",
        "AllocationTypeId",
        F.col("StateLineID").alias("LineID"),
        "RankForUnderlyingPickup",
        "LineTypeID",
        "AllocationBy",
        "StateID",
        "IsExcludefromTransfer",
    )

    updated_all_underlyings = all_underlyings.unionByName(
        state_for_union,
        allowMissingColumns=True,
    )

    # OPT: checkpoint updated_all_underlyings BEFORE its downstream consumers
    # (sm_entity_amounts join below, all 4 state_input_lines passes, and the
    # returned DF used by the orchestrator + build_cost_percentage_by_type).
    # Without this, the union+upstream DAG (state_ordered with row_number
    # Window over 4 tables) re-evaluates 3x. With this, materialize once,
    # downstream consumers scan the checkpoint table.
    # Replaces the outer all_und_final_m3 checkpoint that the orchestrator
    # used to do after this function returned (which couldn't help pass4 or
    # sm_entity_amounts since both were already wired to the lazy plan).
    # Durable Delta, not localCheckpoint: a lost executor would otherwise
    # raise CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND with no lineage to recompute.
    updated_all_underlyings = checkpoint(
        spark,
        updated_all_underlyings,
        "state_updated_all_und",
        cfg,
        checkpoint_mode=DELTA_CHECKPOINT_MODE,
    )

    # --- State entity amounts (by-amount allocation) ---
    # SQL D3050-D3092 — split into non-CAR (D3054-D3070, unchanged) and CAR
    # (D3074-D3091) branches by PBI 65818.
    _cp_tracking_match = F.concat(
        F.lit("~"),
        F.when(
            F.coalesce(F.col("C.TrackingKey"), F.lit("")) == "",
            F.col("C.InvestmentID").cast("string"),
        ).otherwise(F.col("C.TrackingKey")),
        F.lit("~"),
    ) == F.col("E.TrackingMatch")

    _sm_amounts_base = (
        enu_ut
        .alias("U")
        .join(
            updated_all_underlyings.alias("E"),
            F.col("U.UnderlyingTypeID") == F.col("E.Underlyingtype"),
        )
        .join(
            cost_pct_snapshot.alias("C"),
            (F.col("E.EntityId") == F.col("C.InvestmentID"))
            & (F.col("C.UnderlyingType") == F.col("E.Underlyingtype"))
            & (F.col("E.AllocationTypeId") == F.col("C.AllocationTypeID"))
            & _cp_tracking_match,
        )
    )

    if is_car:
        # CAR branch (SQL D3074-D3091): no #StatesMapDefaultAllocRuleToLineItem
        # join. StateID/LineID match through the -1 wildcard, and
        # ExcludeFromTransfers comes from #SM_TempBookEffective with the
        # underlying's own flag as fallback.
        sm_entity_amounts = (
            _sm_amounts_base
            .join(
                sm_input.alias("AI"),
                (F.col("E.UnderlyingEntityId") == F.col("AI.EntityID"))
                & (F.col("E.LineTypeID") == F.col("AI.LineTypeID"))
                & (
                    F.when(F.col("E.StateID") == -1, F.lit(1)).otherwise(F.col("E.StateID"))
                    == F.when(F.col("E.StateID") == -1, F.lit(1)).otherwise(F.col("AI.StateID"))
                )
                & (
                    F.when(F.col("E.LineID") == -1, F.lit(1)).otherwise(F.col("E.LineID"))
                    == F.when(F.col("E.LineID") == -1, F.lit(1)).otherwise(F.col("AI.StateLineID"))
                ),
            )
            .join(
                sm_book_eff.alias("B"),
                (F.col("AI.EntityID") == F.col("B.UnderlyingEntityID"))
                & (F.col("AI.StateID") == F.col("B.StateID"))
                & (F.col("AI.StateLineID") == F.col("B.StateLineID"))
                & (F.col("AI.LineTypeID") == F.col("B.LineTypeID"))
                & _b_gated_match(F.col("B.TrackingKey"), F.col("AI.TrackingKey"))
                & _b_gated_match(F.col("B.Tag"), F.col("AI.Tag")),
                "left",
            )
            .filter(
                (F.coalesce(F.col("C.AllocatedAmount"), F.lit(0)) != 0)
                & (F.col("E.AllocationBy") == "AMOUNT")
            )
            .select(
                F.col("E.UnderlyingEntityId"),
                F.col("C.PartnerNumber"),
                F.col("C.Quarter"),
                F.coalesce(F.col("C.CommitmentPercent"), F.lit(0)).alias("CommitmentPercent"),
                F.coalesce(
                    F.col("C.AllocationTypeID"), F.lit(cost_alloc_type_id).cast("int")
                ).alias("AllocationTypeId"),
                F.coalesce(F.col("AI.TrackingKey"), F.lit("")).alias("TrackingKey"),
                F.coalesce(F.col("AI.Tag"), F.lit("")).alias("Tag"),
                F.col("AI.StateLineID").alias("LineID"),
                F.coalesce(F.col("AI.Amount"), F.lit(0)).alias("InputAmount"),
                F.coalesce(F.col("C.AllocatedAmount"), F.lit(0)).alias("AllocatedAmount"),
                F.col("C.InvestmentID").alias("CostEntityId"),
                F.coalesce(F.col("C.UnderlyingType"), F.lit(entity_ut).cast("int")).alias(
                    "UnderlyingTypeId"
                ),
                F.col("AI.LineTypeID"),
                F
                .coalesce(
                    F.col("B.IsExcludefromTransfer"),
                    F.col("E.IsExcludefromTransfer"),
                )
                .cast("boolean")
                .alias("ExcludeFromTransfers"),
            )
        )
    else:
        sm_entity_amounts = (
            _sm_amounts_base
            .join(
                sm_input.alias("AI"),
                (F.col("E.UnderlyingEntityId") == F.col("AI.EntityID"))
                & (F.col("E.LineTypeID") == F.col("AI.LineTypeID"))
                & (F.col("AI.StateID") == F.col("E.StateID"))
                & (F.col("AI.StateLineID") == F.col("E.LineID")),
            )
            .join(
                state_map_dar.alias("M2"),
                (F.col("C.AllocationTypeID") == F.col("M2.RuleID"))
                & (
                    F.when(F.col("M2.StateID") == -1, F.lit(1)).otherwise(F.col("M2.StateID"))
                    == F.when(F.col("M2.StateID") == -1, F.lit(1)).otherwise(F.col("AI.StateID"))
                )
                & (
                    F.when(F.col("M2.SelectedMappingID") == -1, F.lit(1)).otherwise(
                        F.col("M2.SelectedMappingID")
                    )
                    == F.when(F.col("M2.SelectedMappingID") == -1, F.lit(1)).otherwise(
                        F.col("AI.StateLineID")
                    )
                )
                & (
                    F.col("E.IsExcludefromTransfer")
                    == F.col("M2.ExcludeFromTransfers").cast("boolean")
                ),
            )
            .filter(
                (F.col("AI.LineTypeID") == F.col("M2.SourceID"))
                & (F.coalesce(F.col("C.AllocatedAmount"), F.lit(0)) != 0)
                & (F.col("E.AllocationBy") == "AMOUNT")
            )
            .select(
                F.col("E.UnderlyingEntityId"),
                F.col("C.PartnerNumber"),
                F.col("C.Quarter"),
                F.coalesce(F.col("C.CommitmentPercent"), F.lit(0)).alias("CommitmentPercent"),
                F.coalesce(
                    F.col("C.AllocationTypeID"), F.lit(cost_alloc_type_id).cast("int")
                ).alias("AllocationTypeId"),
                F.coalesce(F.col("AI.TrackingKey"), F.lit("")).alias("TrackingKey"),
                F.coalesce(F.col("AI.Tag"), F.lit("")).alias("Tag"),
                F.col("AI.StateLineID").alias("LineID"),
                F.coalesce(F.col("AI.Amount"), F.lit(0)).alias("InputAmount"),
                F.coalesce(F.col("C.AllocatedAmount"), F.lit(0)).alias("AllocatedAmount"),
                F.col("C.InvestmentID").alias("CostEntityId"),
                F.coalesce(F.col("C.UnderlyingType"), F.lit(entity_ut).cast("int")).alias(
                    "UnderlyingTypeId"
                ),
                F.col("AI.LineTypeID"),
                F.col("M2.ExcludeFromTransfers").cast("boolean").alias("ExcludeFromTransfers"),
            )
        )

    # Total amounts per group
    sm_total_amounts = sm_entity_amounts.groupBy(
        "LineID",
        "PartnerNumber",
        "CostEntityId",
        "AllocationTypeId",
        "TrackingKey",
        "Tag",
        "LineTypeID",
    ).agg(F.sum(F.coalesce(F.col("InputAmount"), F.lit(0))).alias("TotalAmount"))

    # Final effective amounts
    sm_eff_amounts = (
        sm_total_amounts
        .alias("T")
        .join(
            sm_entity_amounts.alias("C"),
            (F.col("C.CostEntityId") == F.col("T.CostEntityId"))
            & (F.col("C.AllocationTypeId") == F.col("T.AllocationTypeId"))
            & (F.col("C.TrackingKey") == F.col("T.TrackingKey"))
            & (F.col("C.Tag") == F.col("T.Tag"))
            & (F.col("C.LineID") == F.col("T.LineID"))
            & (F.col("C.PartnerNumber") == F.col("T.PartnerNumber"))
            & (F.col("T.LineTypeID") == F.col("C.LineTypeID")),
        )
        .select(
            F.col("C.UnderlyingEntityId").alias("InvestmentID"),
            F.col("C.PartnerNumber"),
            F
            .when(
                F.col("C.ExcludeFromTransfers") == F.lit(True),
                F.lit("Cost without Transfer Adj %"),
            )
            .otherwise(F.lit("Cost"))
            .alias("AllocationType"),
            F.col("C.Quarter"),
            F.col("C.AllocationTypeId").alias("TypeId"),
            F.col("C.TrackingKey"),
            F.col("C.Tag"),
            F.col("C.LineID").alias("LineId"),
            # Amount-based rows: EffPercentage is 0 (NOT NULL in target), value in EffAmount.
            F.lit(0.0).alias("EffPercentage"),
            F
            .when(
                F.col("T.TotalAmount") != 0,
                F.try_divide(F.col("C.InputAmount"), F.col("T.TotalAmount"))
                * F.col("C.AllocatedAmount"),
            )
            .otherwise(F.lit(0))
            .alias("EffAmount"),
            F.col("C.UnderlyingTypeId"),
            F.col("C.LineTypeID").alias("LineTypeId"),
            F.col("C.ExcludeFromTransfers").cast("boolean").alias("IsExcludefromTransfer"),
        )
    )

    # --- CAR: drop AMOUNT underlyings before building state input lines ---
    # SQL D3112-D3115. The state union at D3044 put AMOUNT rows back into
    # #TempAllUnderlyings after the federal delete; under CAR their effective
    # amounts are now final, so they are removed again before the four
    # #TempInputLines passes (which join #TempAllUnderlyings) and stay removed
    # for every downstream consumer.
    #
    # eqNullSafe: SQL `DELETE ... WHERE AllocationBy = 'AMOUNT'` leaves a row
    # with a NULL AllocationBy in place (NULL = 'AMOUNT' is UNKNOWN, not TRUE).
    # A plain `!= "AMOUNT"` filter would evaluate to NULL and drop that row.
    if is_car:
        updated_all_underlyings = updated_all_underlyings.filter(
            ~F.col("AllocationBy").eqNullSafe(F.lit("AMOUNT"))
        )

    # --- State input lines (4-pass insert-delete pattern) ---
    # SQL D3118-D3217. PBI 65818 added to every pass:
    #   - B.LineTypeID = I.LineTypeID in the #SM_TempBookEffective join
    #   - LEFT JOIN #TempAllUnderlyings AI, whose rule wins when it matched
    #     (CASE WHEN AI.LineID IS NOT NULL THEN AI.AllocationTypeId ELSE ...)
    #   - LineTypeID and a real IsExcludefromTransfer on the output
    sm_state_lines = _tbl(spark, "SM_StateLines", cfg)

    # LEFT JOIN #TempAllUnderlyings AI ON I.EntityID = AI.UnderlyingEntityId
    #   AND I.StateID = AI.StateID AND I.StateLineid = AI.LineID
    #
    # OPT (Rule 36 + lessons_learned 2.2): 4 consumers (passes 1-4) on top of a
    # .distinct() shuffle. Without a checkpoint the distinct re-executes once
    # per pass, and under CAR it sits on top of the AMOUNT filter applied just
    # above rather than directly on the state_updated_all_und checkpoint.
    # Delta checkpoint via Common_V2.core.checkpoint (house standard); 1.1 also
    # prescribes Delta at 3+ consumers. 1.2 pre-flight: every column is
    # re-aliased to AI_* here, so nothing dot-qualified crosses the checkpoint;
    # .alias("AI") is applied afterwards by _ai_join_cond's consumers.
    _ai_cols = checkpoint(
        spark,
        updated_all_underlyings.select(
            F.col("UnderlyingEntityId").alias("AI_UnderlyingEntityId"),
            F.col("StateID").alias("AI_StateID"),
            F.col("LineID").alias("AI_LineID"),
            F.col("AllocationTypeId").alias("AI_AllocationTypeId"),
            F.col("IsExcludefromTransfer").alias("AI_IsExcludefromTransfer"),
            F.col("AllocationBy").alias("AI_AllocationBy"),
        ).distinct(),
        "state_ai_cols",
        cfg,
    )

    def _ai_join_cond(percent_only: bool):
        cond = (
            (F.col("I.EntityID") == F.col("AI.AI_UnderlyingEntityId"))
            & (F.col("I.StateID") == F.col("AI.AI_StateID"))
            & (F.col("I.StateLineID") == F.col("AI.AI_LineID"))
        )
        if percent_only:
            cond = cond & (F.col("AI.AI_AllocationBy") == "PERCENT")
        return cond

    # TypeID = CASE WHEN AI.LineID IS NOT NULL THEN AI.AllocationTypeId
    #               ELSE ISNULL(B.AdjustmentAllocationTypeID, @CostAllocationTypeID) END
    _type_id = F.when(
        F.col("AI.AI_LineID").isNotNull(),
        F.col("AI.AI_AllocationTypeId"),
    ).otherwise(
        F.coalesce(
            F.col("B.AdjustmentAllocationTypeID"),
            F.lit(cost_alloc_type_id).cast("int"),
        )
    )

    # Pass 1: Both StateLineID != -1 AND StateID != -1
    pass1 = (
        sm_input
        .alias("I")
        .join(
            sm_state_lines.alias("K"),
            (F.col("I.StateID") == F.col("K.StateID"))
            & (F.col("I.StateLineID") == F.col("K.StateFieldID")),
        )
        .join(
            sm_book_eff.alias("B"),
            (F.col("I.EntityID") == F.col("B.UnderlyingEntityID"))
            & (F.col("I.StateLineID") == F.col("B.StateLineID"))
            & (F.col("B.StateID") == F.col("I.StateID"))
            & (F.col("B.LineTypeID") == F.col("I.LineTypeID"))
            & _b_gated_match(F.col("B.TrackingKey"), F.col("I.TrackingKey"))
            & _b_gated_match(F.col("B.Tag"), F.col("I.Tag")),
        )
        .join(_ai_cols.alias("AI"), _ai_join_cond(percent_only=False), "left")
        .filter(
            (F.coalesce(F.col("B.StateLineID"), F.lit(-1)) != -1)
            & (F.coalesce(F.col("B.StateID"), F.lit(-1)) != -1)
        )
        .select(
            F.col("I.EntityID").alias("UnderlyingEntityID"),
            F.col("I.StateLineID").alias("LineID"),
            F.col("I.StateID").alias("StateId"),
            _type_id.alias("TypeID"),
            F.coalesce(F.col("B.TrackingKey"), F.lit("")).alias("TrackingKey"),
            F.coalesce(F.col("I.Tag"), F.lit("")).alias("Tag"),
            F.col("B.LineTypeID"),
            F.coalesce(F.col("B.IsExcludefromTransfer"), F.lit(False)).alias(
                "IsExcludefromTransfer"
            ),
        )
        .distinct()
    )

    # The legacy shape applies each pass to the rows left by the preceding
    # pass.  outputV2 can build all four candidates independently and retain
    # only the first matching priority.  That is equivalent because the
    # legacy anti-joins remove rows by this same input key (EntityID,
    # StateLineID, StateID, LineTypeID), while avoiding repeated expansion of
    # every earlier pass in the final DAG.
    # Remove pass 1 matched from sm_input.
    # LineTypeID is now part of the B join, so it is part of the delete key.
    _p1_keys = pass1.select(
        F.col("UnderlyingEntityID").alias("k_ent"),
        F.col("LineID").alias("k_line"),
        F.col("StateId").alias("k_state"),
        F.col("LineTypeID").alias("k_lt"),
    ).distinct()
    sm_remaining_1 = (
        sm_input
        if collapse_state_passes
        else sm_input.alias("I").join(
            _p1_keys.alias("MK"),
            (F.col("I.EntityID") == F.col("MK.k_ent"))
            & (F.col("I.StateLineID") == F.col("MK.k_line"))
            & (F.col("I.StateID") == F.col("MK.k_state"))
            & (F.col("I.LineTypeID") == F.col("MK.k_lt")),
            "left_anti",
        )
    )

    # Pass 2: StateLineID = -1, StateID != -1
    pass2 = (
        sm_remaining_1
        .alias("I")
        .join(sm_state_lines.alias("K"), F.col("I.StateID") == F.col("K.StateID"))
        .join(
            sm_book_eff.alias("B"),
            (F.col("I.EntityID") == F.col("B.UnderlyingEntityID"))
            & (F.col("B.StateID") == F.col("I.StateID"))
            & (F.col("B.LineTypeID") == F.col("I.LineTypeID"))
            & _b_gated_match(F.col("B.TrackingKey"), F.col("I.TrackingKey"))
            & _b_gated_match(F.col("B.Tag"), F.col("I.Tag")),
        )
        .join(_ai_cols.alias("AI"), _ai_join_cond(percent_only=False), "left")
        .filter(
            (F.coalesce(F.col("B.StateLineID"), F.lit(-1)) == -1)
            & (F.coalesce(F.col("B.StateID"), F.lit(-1)) != -1)
        )
        .select(
            F.col("I.EntityID").alias("UnderlyingEntityID"),
            F.col("I.StateLineID").alias("LineID"),
            F.col("I.StateID").alias("StateId"),
            _type_id.alias("TypeID"),
            F.coalesce(F.col("B.TrackingKey"), F.lit("")).alias("TrackingKey"),
            F.coalesce(F.col("I.Tag"), F.lit("")).alias("Tag"),
            F.col("B.LineTypeID"),
            F.coalesce(F.col("B.IsExcludefromTransfer"), F.lit(False)).alias(
                "IsExcludefromTransfer"
            ),
        )
        .distinct()
    )

    _p2_keys = pass2.select(
        F.col("UnderlyingEntityID").alias("k_ent"),
        F.col("LineID").alias("k_line"),
        F.col("StateId").alias("k_state"),
        F.col("LineTypeID").alias("k_lt"),
    ).distinct()
    sm_remaining_2 = (
        sm_input
        if collapse_state_passes
        else sm_remaining_1.alias("I").join(
            _p2_keys.alias("MK"),
            (F.col("I.EntityID") == F.col("MK.k_ent"))
            & (F.col("I.StateLineID") == F.col("MK.k_line"))
            & (F.col("I.StateID") == F.col("MK.k_state"))
            & (F.col("I.LineTypeID") == F.col("MK.k_lt")),
            "left_anti",
        )
    )

    # Pass 3: StateLineID != -1, StateID = -1
    pass3 = (
        sm_remaining_2
        .alias("I")
        .join(sm_state_lines.alias("K"), F.col("I.StateID") == F.col("K.StateID"))
        .join(
            sm_book_eff.alias("B"),
            (F.col("I.EntityID") == F.col("B.UnderlyingEntityID"))
            & (F.col("B.StateLineID") == F.col("I.StateLineID"))
            & (F.col("B.LineTypeID") == F.col("I.LineTypeID"))
            & _b_gated_match(F.col("B.TrackingKey"), F.col("I.TrackingKey"))
            & _b_gated_match(F.col("B.Tag"), F.col("I.Tag")),
        )
        .join(_ai_cols.alias("AI"), _ai_join_cond(percent_only=False), "left")
        .filter(
            (F.coalesce(F.col("B.StateLineID"), F.lit(-1)) != -1)
            & (F.coalesce(F.col("B.StateID"), F.lit(-1)) == -1)
        )
        .select(
            F.col("I.EntityID").alias("UnderlyingEntityID"),
            F.col("I.StateLineID").alias("LineID"),
            F.col("I.StateID").alias("StateId"),
            _type_id.alias("TypeID"),
            F.coalesce(F.col("B.TrackingKey"), F.lit("")).alias("TrackingKey"),
            F.coalesce(F.col("I.Tag"), F.lit("")).alias("Tag"),
            F.col("B.LineTypeID"),
            F.coalesce(F.col("B.IsExcludefromTransfer"), F.lit(False)).alias(
                "IsExcludefromTransfer"
            ),
        )
        .distinct()
    )

    _p3_keys = pass3.select(
        F.col("UnderlyingEntityID").alias("k_ent"),
        F.col("LineID").alias("k_line"),
        F.col("StateId").alias("k_state"),
        F.col("LineTypeID").alias("k_lt"),
    ).distinct()
    sm_remaining_3 = (
        sm_input
        if collapse_state_passes
        else sm_remaining_2.alias("I").join(
            _p3_keys.alias("MK"),
            (F.col("I.EntityID") == F.col("MK.k_ent"))
            & (F.col("I.StateLineID") == F.col("MK.k_line"))
            & (F.col("I.StateID") == F.col("MK.k_state"))
            & (F.col("I.LineTypeID") == F.col("MK.k_lt")),
            "left_anti",
        )
    )

    # Pass 4: Remaining — LEFT JOIN fallback (SQL D3204-D3217).
    # LineTypeID here comes from the INPUT row (I.LineTypeID), not from B,
    # because B is an outer join that may not have matched.
    pass4 = (
        sm_remaining_3
        .alias("I")
        .join(
            sm_state_lines.alias("K"),
            (F.col("I.StateID") == F.col("K.StateID"))
            & (F.col("I.StateLineID") == F.col("K.StateFieldID")),
        )
        .join(
            sm_book_eff.alias("B"),
            (F.col("I.EntityID") == F.col("B.UnderlyingEntityID"))
            & (F.col("B.LineTypeID") == F.col("I.LineTypeID"))
            & _b_gated_match(F.col("B.TrackingKey"), F.col("I.TrackingKey"))
            & _b_gated_match(F.col("B.Tag"), F.col("I.Tag")),
            "left",
        )
        .join(_ai_cols.alias("AI"), _ai_join_cond(percent_only=True), "left")
        .select(
            F.col("I.EntityID").alias("UnderlyingEntityID"),
            F.col("I.StateLineID").alias("LineID"),
            F.col("I.StateID").alias("StateId"),
            _type_id.alias("TypeID"),
            F.coalesce(F.col("B.TrackingKey"), F.coalesce(F.col("I.TrackingKey"), F.lit(""))).alias(
                "TrackingKey"
            ),
            F.coalesce(F.col("I.Tag"), F.lit("")).alias("Tag"),
            F.col("I.LineTypeID"),
            F.coalesce(
                F.col("B.IsExcludefromTransfer"),
                F.coalesce(F.col("AI.AI_IsExcludefromTransfer"), F.lit(False)),
            ).alias("IsExcludefromTransfer"),
        )
        .distinct()
    )

    # Union all passes.  In the optimized shape, retain every distinct row
    # from the earliest pass that matched each input key.  This reproduces the
    # insert/delete precedence of the legacy chain, including multiple rows
    # emitted by the winning pass.
    if collapse_state_passes:
        prioritized = (
            pass1
            .withColumn("_pass_priority", F.lit(1))
            .unionByName(
                pass2.withColumn("_pass_priority", F.lit(2)),
                allowMissingColumns=True,
            )
            .unionByName(
                pass3.withColumn("_pass_priority", F.lit(3)),
                allowMissingColumns=True,
            )
            .unionByName(
                pass4.withColumn("_pass_priority", F.lit(4)),
                allowMissingColumns=True,
            )
        )
        priority_window = Window.partitionBy(
            "UnderlyingEntityID", "LineID", "StateId", "LineTypeID"
        )
        state_input_lines = (
            prioritized
            .withColumn(
                "_winning_priority",
                F.min("_pass_priority").over(priority_window),
            )
            .filter(
                F.col("UnderlyingEntityID").isNull()
                | F.col("LineID").isNull()
                | F.col("StateId").isNull()
                | F.col("LineTypeID").isNull()
                | (F.col("_pass_priority") == F.col("_winning_priority"))
            )
            .drop("_pass_priority", "_winning_priority")
        )
    else:
        state_input_lines = (
            pass1
            .unionByName(pass2, allowMissingColumns=True)
            .unionByName(pass3, allowMissingColumns=True)
            .unionByName(pass4, allowMissingColumns=True)
        )

    _log_timing("build_state_allocation_input", t0)
    return updated_all_underlyings, state_input_lines, sm_eff_amounts


# ---------------------------------------------------------------------------
# build_state_entities
# SQL lines: 6150-6210
# Row count: POSSIBLY-EMPTY
# ---------------------------------------------------------------------------
def build_state_entities(
    spark: SparkSession,
    cfg: dict,
    state_input_lines: DataFrame,
    non_dated: DataFrame,
    dated: DataFrame,
) -> tuple:
    """Build state non-dated/dated entities from SM_StateLines.

    Non-dated: SM_StateLines WHERE TransactionDate IS NULL.
    Dated: PE Book → QuarterDates, Standard → QuarterMonth.

    Returns: (updated_non_dated, updated_dated)
    """
    t0 = time.time()
    logger.info("[SECTION] build_state_entities")

    if state_input_lines is None:
        return non_dated, dated

    alloc_type_name = cfg.get("allocation_type_name", "")
    is_dated_transfers = cfg.get("is_dated_transfers_configured", "")
    is_pe_book_dated = alloc_type_name == "PE Book Allocation" and is_dated_transfers == "C"

    sm_state_lines = _tbl(spark, "SM_StateLines", cfg)

    # State non-dated: TransactionDate IS NULL
    state_non_dated = (
        state_input_lines
        .alias("L")
        .join(
            sm_state_lines.alias("K"),
            (F.col("K.StateFieldID") == F.col("L.LineID"))
            & (F.col("L.StateId") == F.col("K.StateID"))
            & (F.col("K.TransactionDate").isNull()),
        )
        .select(
            F.col("L.UnderlyingEntityID"),
            F.col("L.TypeID"),
            F.col("L.TrackingKey"),
            F.col("L.Tag"),
            F.coalesce(F.col("L.IsExcludefromTransfer"), F.lit(False)).alias(
                "IsExcludefromTransfer"
            ),
            F.col("K.StateID"),
            # PBI 65818 (SQL D3225-D3226): state non-dated entities now carry
            # the line type through to the percentage load.
            F.col("L.LineTypeID"),
        )
        .distinct()
    )

    non_dated_updated = non_dated.unionByName(state_non_dated, allowMissingColumns=True)

    # State dated
    if is_pe_book_dated:
        state_dated = (
            state_input_lines
            .alias("L")
            .join(
                sm_state_lines.alias("K"),
                (F.col("K.StateFieldID") == F.col("L.LineID"))
                & (F.col("L.StateId") == F.col("K.StateID")),
            )
            .join(
                _tbl(spark, "QuarterDates", cfg).alias("D"),
                F.col("K.TransactionDate") == F.col("D.StartDate"),
            )
            .filter(F.col("K.TransactionDate").isNotNull())
            .select(
                F.coalesce(F.col("D.Quarter"), F.lit("Q0")).alias("Quarter"),
                F.col("L.UnderlyingEntityID"),
                F.col("L.TypeID"),
                F.col("L.TrackingKey"),
                F.col("L.Tag"),
                F.coalesce(F.col("L.IsExcludefromTransfer"), F.lit(False)).alias(
                    "IsExcludefromTransfer"
                ),
                F.col("L.LineID"),
                F.col("D.Preference"),
                # PBI 65818 (SQL D3234-D3235)
                F.col("L.LineTypeID"),
            )
            .distinct()
        )
    else:
        state_dated = (
            state_input_lines
            .alias("L")
            .join(
                sm_state_lines.alias("K"),
                (F.col("K.StateFieldID") == F.col("L.LineID"))
                & (F.col("L.StateId") == F.col("K.StateID")),
            )
            .join(
                F.broadcast(_tbl(spark, "ENU_DF_DataList", cfg)).alias("D"),
                (
                    F.col("D.LookUpValue")
                    == F.coalesce(
                        F.month(F.col("K.TransactionDate")),
                        F.lit(-1),
                    ).cast("string")
                )
                & (F.col("D.Category") == "QuarterMonth"),
            )
            .select(
                F.col("D.LookUpData").alias("Quarter"),
                F.col("L.UnderlyingEntityID"),
                F.col("L.TypeID"),
                F.col("L.TrackingKey"),
                F.col("L.Tag"),
                F.coalesce(F.col("L.IsExcludefromTransfer"), F.lit(False)).alias(
                    "IsExcludefromTransfer"
                ),
                F.col("L.LineID"),
                F.lit(None).cast("int").alias("Preference"),
                # PBI 65818 (SQL D3244-D3245)
                F.col("L.LineTypeID"),
            )
            .distinct()
        )

    dated_updated = dated.unionByName(state_dated, allowMissingColumns=True)

    _log_timing("build_state_entities", t0)
    return non_dated_updated, dated_updated
