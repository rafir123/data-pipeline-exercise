from datetime import timedelta

import dagster as dg

from .assets import company_inventory, network_events


INVENTORY_REFRESH_INTERVAL = timedelta(hours=24)

inventory_refresh_job = dg.define_asset_job(
    name="inventory_refresh_job",
    selection=dg.AssetSelection.assets(company_inventory),
    description="Refresh persisted company inventory.",
)

network_polling_job = dg.define_asset_job(
    name="network_polling_job",
    selection=dg.AssetSelection.assets(network_events),
    description="Collect and publish vendor network observations.",
)

bootstrap_job = dg.define_asset_job(
    name="bootstrap_job",
    selection=dg.AssetSelection.assets(
        company_inventory,
        network_events,
    ),
    description="Refresh inventory and publish network observations.",
)

PIPELINE_JOB_NAMES = (
    "inventory_refresh_job",
    "network_polling_job",
    "bootstrap_job",
)


def _get_active_run(
    context: dg.ScheduleEvaluationContext,
) -> dg.DagsterRun | None:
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
    job=bootstrap_job,
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
def network_polling_schedule(
    context: dg.ScheduleEvaluationContext,
):
    active_run = _get_active_run(context)

    if active_run is not None:
        return dg.SkipReason(
            f"Pipeline run {active_run.run_id} "
            f"({active_run.job_name}) is still active"
        )

    scheduled_time = context.scheduled_execution_time

    if scheduled_time is None:
        return dg.SkipReason("Scheduled execution time unavailable")

    inventory_key = dg.AssetKey("company_inventory")
    network_events_key = dg.AssetKey("network_events")

    materialization = (
        context.instance.get_latest_materialization_event(
            inventory_key
        )
    )

    refresh_inventory = (
        materialization is None
        or scheduled_time.timestamp() - materialization.timestamp
        >= INVENTORY_REFRESH_INTERVAL.total_seconds()
    )

    if refresh_inventory:
        context.log.info(
            "Inventory is missing or stale; refreshing before polling"
        )

        selected_assets = [
            inventory_key,
            network_events_key,
        ]
    else:
        selected_assets = [network_events_key]

    return dg.RunRequest(
        run_key=scheduled_time.isoformat(),
        asset_selection=selected_assets,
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
    ],
    resources={
        "io_manager": dg.FilesystemIOManager(),
    },
)
