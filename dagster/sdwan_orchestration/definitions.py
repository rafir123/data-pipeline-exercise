import dagster as dg

from sdwan_orchestration.settings import SETTINGS


@dg.asset(description="Confirms the code location loaded. The exercise replaces this asset.")
def pipeline_scaffold(context) -> dict:
    context.log.info("Pipeline scaffold asset loaded successfully.")
    return {
        "vendor_api_base": SETTINGS.vendor_api_base,
        "kafka_bootstrap": SETTINGS.kafka_bootstrap,
        "network_events_topic": SETTINGS.network_events_topic,
        "network_incidents_topic": SETTINGS.network_incidents_topic,
    }


defs = dg.Definitions(assets=[pipeline_scaffold])
