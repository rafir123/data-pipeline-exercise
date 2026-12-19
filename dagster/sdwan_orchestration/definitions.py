import dagster as dg

from .assets import company_inventory, network_events


inventory_refresh_job = dg.define_asset_job(
    name="inventory_refresh_job",
    selection=dg.AssetSelection.assets(company_inventory),
    description="Refresh persisted company inventory.",
)

network_polling_job = dg.define_asset_job(
    name="network_polling_job",
    selection=dg.AssetSelection.assets(network_events),
    description="Collect, enrich, and publish vendor network observations.",
)

bootstrap_job = dg.define_asset_job(
    name="bootstrap_job",
    selection=dg.AssetSelection.assets(
        company_inventory,
        network_events,
    ),
    description="Initialize company inventory and publish network observations.",
)


PIPELINE_JOB_NAMES = (
    "inventory_refresh_job",
    "network_polling_job",
    "bootstrap_job",
)


def _get_active_run(
    context: dg.ScheduleEvaluationContext,
) -> dg.DagsterRun | None:
    """Return an active pipeline run, if one exists."""
    active_statuses = [
        dg.DagsterRunStatus.NOT_STARTED,
        dg.DagsterRunStatus.QUEUED,
        dg.DagsterRunStatus.STARTING,
        dg.DagsterRunStatus.STARTED,
        dg.DagsterRunStatus.CANCELING,
    ]

    for job_name in PIPELINE_JOB_NAMES:
        runs = context.instance.get_runs(
            filters=dg.RunsFilter(
                job_name=job_name,
                statuses=active_statuses,
            ),
            limit=1,
        )

        if runs:
            return runs[0]

    return None


@dg.schedule(
    cron_schedule="*/3 * * * *",
    jobs=[network_polling_job, bootstrap_job],
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def network_polling_schedule(
    context: dg.ScheduleEvaluationContext,
):
    """Poll vendor hosts without accumulating overlapping runs."""
    active_run = _get_active_run(context)

    if active_run is not None:
        return dg.SkipReason(
            f"Pipeline run {active_run.run_id} "
            f"({active_run.job_name}) is still active"
        )

    inventory_materialization = (
        context.instance.get_latest_materialization_event(
            dg.AssetKey("company_inventory")
        )
    )

    scheduled_time = context.scheduled_execution_time

    run_key = (
        scheduled_time.isoformat()
        if scheduled_time is not None
        else None
    )

    if inventory_materialization is None:
        context.log.info(
            "Company inventory has not been materialized; "
            "launching bootstrap job"
        )

        return dg.RunRequest(
            run_key=run_key,
            job_name="bootstrap_job",
        )

    return dg.RunRequest(
        run_key=run_key,
        job_name="network_polling_job",
    )


@dg.schedule(
    cron_schedule="1 0 * * *",
    job=inventory_refresh_job,
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def inventory_refresh_schedule(
    context: dg.ScheduleEvaluationContext,
):
    """Refresh company inventory independently of network polling."""
    active_run = _get_active_run(context)

    if active_run is not None:
        return dg.SkipReason(
            f"Inventory refresh skipped because "
            f"{active_run.job_name} is still active"
        )

    scheduled_time = context.scheduled_execution_time

    return dg.RunRequest(
        run_key=(
            scheduled_time.isoformat()
            if scheduled_time is not None
            else None
        ),
    )


defs = dg.Definitions(
    assets=[
        company_inventory,
        network_events,
    ],
    jobs=[
        inventory_refresh_job,
        network_polling_job,
        bootstrap_job,
    ],
    schedules=[
        network_polling_schedule,
        inventory_refresh_schedule,
    ],
    resources={
        "io_manager": dg.FilesystemIOManager(),
    },
)
