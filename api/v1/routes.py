from fastapi import APIRouter, Depends, HTTPException, Request, status

from core.settings import Settings, get_settings
from db.kafka import Producer
from schemas.events import BatchAcceptedItem, BatchResponse, EventBatchIn, EventIn
from utils.auth import require_api_key
from utils.events import choose_partition_key, enrich_event, to_jsonable_dict, validate_event_size

router = APIRouter()


def get_producer(request: Request) -> Producer:
    return request.app.state.producer


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request) -> dict[str, str]:
    producer = getattr(request.app.state, "producer", None)
    if producer is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Producer is not initialized",
        )
    return {"status": "ready"}


@router.post("/events", response_model=BatchResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_event(
    event: EventIn,
    request: Request,
    project_id: str = Depends(require_api_key),
    producer: Producer = Depends(get_producer),
    settings: Settings = Depends(get_settings),
) -> BatchResponse:
    batch = EventBatchIn(events=[event])
    return await create_batch(batch, request, project_id, producer, settings)


@router.post("/batch", response_model=BatchResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_batch(
    batch: EventBatchIn,
    request: Request,
    project_id: str = Depends(require_api_key),
    producer: Producer = Depends(get_producer),
    settings: Settings = Depends(get_settings),
) -> BatchResponse:
    if len(batch.events) > settings.limits.max_batch_size:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=f"Batch size exceeds {settings.limits.max_batch_size} events",
        )

    accepted_items: list[BatchAcceptedItem] = []
    for event in batch.events:
        validate_event_size(event, settings)
        enriched = enrich_event(event, request, project_id)
        try:
            await producer.send(
                topic=settings.kafka.topic_raw,
                key=choose_partition_key(event),
                value=to_jsonable_dict(enriched.model_dump()),
            )
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Kafka is temporarily unavailable",
            ) from exc
        accepted_items.append(BatchAcceptedItem(event_id=event.event_id))

    return BatchResponse(
        accepted=len(accepted_items),
        rejected=0,
        events=accepted_items,
    )
