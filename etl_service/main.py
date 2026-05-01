import logging

from etl_service.clickhouse import ClickHouseEventsWriter
from etl_service.etl import KafkaToClickHouseEtl
from etl_service.settings import get_settings


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = get_settings()
    writer = ClickHouseEventsWriter(settings.clickhouse)
    service = KafkaToClickHouseEtl(settings=settings, writer=writer)
    service.run()


if __name__ == "__main__":
    main()
