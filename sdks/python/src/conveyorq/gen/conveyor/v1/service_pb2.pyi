import datetime
from conveyor.v1 import task_pb2 as _task_pb2
from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import Any as _Any, ClassVar as _ClassVar, Optional as _Optional, Union as _Union
DESCRIPTOR: _descriptor.FileDescriptor

class TaskOutcome(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    TASK_OUTCOME_UNSPECIFIED: _ClassVar[TaskOutcome]
    TASK_OUTCOME_SUCCESS: _ClassVar[TaskOutcome]
    TASK_OUTCOME_RETRY: _ClassVar[TaskOutcome]
    TASK_OUTCOME_SKIP_RETRY: _ClassVar[TaskOutcome]
    TASK_OUTCOME_RELEASED: _ClassVar[TaskOutcome]
TASK_OUTCOME_UNSPECIFIED: TaskOutcome
TASK_OUTCOME_SUCCESS: TaskOutcome
TASK_OUTCOME_RETRY: TaskOutcome
TASK_OUTCOME_SKIP_RETRY: TaskOutcome
TASK_OUTCOME_RELEASED: TaskOutcome

class EnqueueRequest(_message.Message):
    __slots__ = ('task_id', 'queue', 'type', 'payload', 'content_type', 'metadata', 'max_retry', 'timeout', 'deadline', 'process_at', 'process_in', 'unique_key', 'unique_ttl', 'priority', 'retention', 'group', 'expires_in', 'expires_at', 'depends_on', 'concurrency_key', 'retry_policy')

    class MetadataEntry(_message.Message):
        __slots__ = ('key', 'value')
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str

        def __init__(self, key: _Optional[str]=..., value: _Optional[str]=...) -> None:
            ...
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    CONTENT_TYPE_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    MAX_RETRY_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_FIELD_NUMBER: _ClassVar[int]
    PROCESS_AT_FIELD_NUMBER: _ClassVar[int]
    PROCESS_IN_FIELD_NUMBER: _ClassVar[int]
    UNIQUE_KEY_FIELD_NUMBER: _ClassVar[int]
    UNIQUE_TTL_FIELD_NUMBER: _ClassVar[int]
    PRIORITY_FIELD_NUMBER: _ClassVar[int]
    RETENTION_FIELD_NUMBER: _ClassVar[int]
    GROUP_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    DEPENDS_ON_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    RETRY_POLICY_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    queue: str
    type: str
    payload: bytes
    content_type: str
    metadata: _containers.ScalarMap[str, str]
    max_retry: int
    timeout: _duration_pb2.Duration
    deadline: _timestamp_pb2.Timestamp
    process_at: _timestamp_pb2.Timestamp
    process_in: _duration_pb2.Duration
    unique_key: str
    unique_ttl: _duration_pb2.Duration
    priority: int
    retention: _duration_pb2.Duration
    group: str
    expires_in: _duration_pb2.Duration
    expires_at: _timestamp_pb2.Timestamp
    depends_on: _containers.RepeatedCompositeFieldContainer[_task_pb2.TaskDependency]
    concurrency_key: str
    retry_policy: _task_pb2.RetryPolicy

    def __init__(self, task_id: _Optional[str]=..., queue: _Optional[str]=..., type: _Optional[str]=..., payload: _Optional[bytes]=..., content_type: _Optional[str]=..., metadata: _Optional[_Mapping[str, str]]=..., max_retry: _Optional[int]=..., timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., deadline: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., process_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., process_in: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., unique_key: _Optional[str]=..., unique_ttl: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., priority: _Optional[int]=..., retention: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., group: _Optional[str]=..., expires_in: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., depends_on: _Optional[_Iterable[_Union[_task_pb2.TaskDependency, _Mapping[_Any, _Any]]]]=..., concurrency_key: _Optional[str]=..., retry_policy: _Optional[_Union[_task_pb2.RetryPolicy, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class EnqueueResponse(_message.Message):
    __slots__ = ('task',)
    TASK_FIELD_NUMBER: _ClassVar[int]
    task: TaskInfo

    def __init__(self, task: _Optional[_Union[TaskInfo, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class EnqueueBatchRequest(_message.Message):
    __slots__ = ('tasks',)
    TASKS_FIELD_NUMBER: _ClassVar[int]
    tasks: _containers.RepeatedCompositeFieldContainer[EnqueueRequest]

    def __init__(self, tasks: _Optional[_Iterable[_Union[EnqueueRequest, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class EnqueueBatchResponse(_message.Message):
    __slots__ = ('results',)
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[EnqueueResult]

    def __init__(self, results: _Optional[_Iterable[_Union[EnqueueResult, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class EnqueueResult(_message.Message):
    __slots__ = ('task', 'error')
    TASK_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    task: TaskInfo
    error: str

    def __init__(self, task: _Optional[_Union[TaskInfo, _Mapping[_Any, _Any]]]=..., error: _Optional[str]=...) -> None:
        ...

class EnqueueTxRequest(_message.Message):
    __slots__ = ('tasks',)
    TASKS_FIELD_NUMBER: _ClassVar[int]
    tasks: _containers.RepeatedCompositeFieldContainer[EnqueueRequest]

    def __init__(self, tasks: _Optional[_Iterable[_Union[EnqueueRequest, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class EnqueueTxResponse(_message.Message):
    __slots__ = ('tasks',)
    TASKS_FIELD_NUMBER: _ClassVar[int]
    tasks: _containers.RepeatedCompositeFieldContainer[TaskInfo]

    def __init__(self, tasks: _Optional[_Iterable[_Union[TaskInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class GetTaskRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class EnqueueStreamRequest(_message.Message):
    __slots__ = ('header', 'chunk', 'commit')
    HEADER_FIELD_NUMBER: _ClassVar[int]
    CHUNK_FIELD_NUMBER: _ClassVar[int]
    COMMIT_FIELD_NUMBER: _ClassVar[int]
    header: EnqueueRequest
    chunk: bytes
    commit: PayloadCommit

    def __init__(self, header: _Optional[_Union[EnqueueRequest, _Mapping[_Any, _Any]]]=..., chunk: _Optional[bytes]=..., commit: _Optional[_Union[PayloadCommit, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class PayloadCommit(_message.Message):
    __slots__ = ('size',)
    SIZE_FIELD_NUMBER: _ClassVar[int]
    size: int

    def __init__(self, size: _Optional[int]=...) -> None:
        ...

class GetTaskResponse(_message.Message):
    __slots__ = ('task',)
    TASK_FIELD_NUMBER: _ClassVar[int]
    task: TaskInfo

    def __init__(self, task: _Optional[_Union[TaskInfo, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class TaskInfo(_message.Message):
    __slots__ = ('id', 'queue', 'type', 'state', 'priority', 'retried', 'max_retry', 'last_error', 'enqueued_at', 'process_at', 'completed_at', 'payload', 'content_type', 'started_at', 'progress', 'progress_message', 'payload_chunked', 'payload_size')
    ID_FIELD_NUMBER: _ClassVar[int]
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    PRIORITY_FIELD_NUMBER: _ClassVar[int]
    RETRIED_FIELD_NUMBER: _ClassVar[int]
    MAX_RETRY_FIELD_NUMBER: _ClassVar[int]
    LAST_ERROR_FIELD_NUMBER: _ClassVar[int]
    ENQUEUED_AT_FIELD_NUMBER: _ClassVar[int]
    PROCESS_AT_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_AT_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    CONTENT_TYPE_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_MESSAGE_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_CHUNKED_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_SIZE_FIELD_NUMBER: _ClassVar[int]
    id: str
    queue: str
    type: str
    state: _task_pb2.TaskState
    priority: int
    retried: int
    max_retry: int
    last_error: str
    enqueued_at: _timestamp_pb2.Timestamp
    process_at: _timestamp_pb2.Timestamp
    completed_at: _timestamp_pb2.Timestamp
    payload: bytes
    content_type: str
    started_at: _timestamp_pb2.Timestamp
    progress: int
    progress_message: str
    payload_chunked: bool
    payload_size: int

    def __init__(self, id: _Optional[str]=..., queue: _Optional[str]=..., type: _Optional[str]=..., state: _Optional[_Union[_task_pb2.TaskState, str]]=..., priority: _Optional[int]=..., retried: _Optional[int]=..., max_retry: _Optional[int]=..., last_error: _Optional[str]=..., enqueued_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., process_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., completed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., payload: _Optional[bytes]=..., content_type: _Optional[str]=..., started_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., progress: _Optional[int]=..., progress_message: _Optional[str]=..., payload_chunked: _Optional[bool]=..., payload_size: _Optional[int]=...) -> None:
        ...

class WorkerMessage(_message.Message):
    __slots__ = ('hello', 'credit', 'result', 'heartbeat', 'batch_result', 'progress', 'payload_ack')
    HELLO_FIELD_NUMBER: _ClassVar[int]
    CREDIT_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_FIELD_NUMBER: _ClassVar[int]
    BATCH_RESULT_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_ACK_FIELD_NUMBER: _ClassVar[int]
    hello: Hello
    credit: Credit
    result: Result
    heartbeat: Heartbeat
    batch_result: BatchResult
    progress: Progress
    payload_ack: PayloadAck

    def __init__(self, hello: _Optional[_Union[Hello, _Mapping[_Any, _Any]]]=..., credit: _Optional[_Union[Credit, _Mapping[_Any, _Any]]]=..., result: _Optional[_Union[Result, _Mapping[_Any, _Any]]]=..., heartbeat: _Optional[_Union[Heartbeat, _Mapping[_Any, _Any]]]=..., batch_result: _Optional[_Union[BatchResult, _Mapping[_Any, _Any]]]=..., progress: _Optional[_Union[Progress, _Mapping[_Any, _Any]]]=..., payload_ack: _Optional[_Union[PayloadAck, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class ServerMessage(_message.Message):
    __slots__ = ('welcome', 'dispatch', 'cancel', 'ping', 'batch_dispatch', 'payload_chunk')
    WELCOME_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_FIELD_NUMBER: _ClassVar[int]
    CANCEL_FIELD_NUMBER: _ClassVar[int]
    PING_FIELD_NUMBER: _ClassVar[int]
    BATCH_DISPATCH_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_CHUNK_FIELD_NUMBER: _ClassVar[int]
    welcome: Welcome
    dispatch: Dispatch
    cancel: Cancel
    ping: Ping
    batch_dispatch: BatchDispatch
    payload_chunk: PayloadChunk

    def __init__(self, welcome: _Optional[_Union[Welcome, _Mapping[_Any, _Any]]]=..., dispatch: _Optional[_Union[Dispatch, _Mapping[_Any, _Any]]]=..., cancel: _Optional[_Union[Cancel, _Mapping[_Any, _Any]]]=..., ping: _Optional[_Union[Ping, _Mapping[_Any, _Any]]]=..., batch_dispatch: _Optional[_Union[BatchDispatch, _Mapping[_Any, _Any]]]=..., payload_chunk: _Optional[_Union[PayloadChunk, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class Hello(_message.Message):
    __slots__ = ('queues', 'concurrency', 'labels', 'sdk_version', 'min_server_version', 'batch_types', 'payload_streaming')

    class QueuesEntry(_message.Message):
        __slots__ = ('key', 'value')
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int

        def __init__(self, key: _Optional[str]=..., value: _Optional[int]=...) -> None:
            ...

    class LabelsEntry(_message.Message):
        __slots__ = ('key', 'value')
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str

        def __init__(self, key: _Optional[str]=..., value: _Optional[str]=...) -> None:
            ...
    QUEUES_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    SDK_VERSION_FIELD_NUMBER: _ClassVar[int]
    MIN_SERVER_VERSION_FIELD_NUMBER: _ClassVar[int]
    BATCH_TYPES_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_STREAMING_FIELD_NUMBER: _ClassVar[int]
    queues: _containers.ScalarMap[str, int]
    concurrency: int
    labels: _containers.ScalarMap[str, str]
    sdk_version: str
    min_server_version: str
    batch_types: _containers.RepeatedScalarFieldContainer[str]
    payload_streaming: bool

    def __init__(self, queues: _Optional[_Mapping[str, int]]=..., concurrency: _Optional[int]=..., labels: _Optional[_Mapping[str, str]]=..., sdk_version: _Optional[str]=..., min_server_version: _Optional[str]=..., batch_types: _Optional[_Iterable[str]]=..., payload_streaming: _Optional[bool]=...) -> None:
        ...

class Credit(_message.Message):
    __slots__ = ('n',)
    N_FIELD_NUMBER: _ClassVar[int]
    n: int

    def __init__(self, n: _Optional[int]=...) -> None:
        ...

class Result(_message.Message):
    __slots__ = ('task_id', 'outcome', 'error_msg', 'result')
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    ERROR_MSG_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    outcome: TaskOutcome
    error_msg: str
    result: bytes

    def __init__(self, task_id: _Optional[str]=..., outcome: _Optional[_Union[TaskOutcome, str]]=..., error_msg: _Optional[str]=..., result: _Optional[bytes]=...) -> None:
        ...

class Heartbeat(_message.Message):
    __slots__ = ('active_task_ids',)
    ACTIVE_TASK_IDS_FIELD_NUMBER: _ClassVar[int]
    active_task_ids: _containers.RepeatedScalarFieldContainer[str]

    def __init__(self, active_task_ids: _Optional[_Iterable[str]]=...) -> None:
        ...

class WebhookHeartbeatRequest(_message.Message):
    __slots__ = ('lease_token',)
    LEASE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    lease_token: str

    def __init__(self, lease_token: _Optional[str]=...) -> None:
        ...

class WebhookHeartbeatResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class WebhookReportResultRequest(_message.Message):
    __slots__ = ('lease_token', 'outcome', 'error_msg', 'result')
    LEASE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    ERROR_MSG_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    lease_token: str
    outcome: TaskOutcome
    error_msg: str
    result: bytes

    def __init__(self, lease_token: _Optional[str]=..., outcome: _Optional[_Union[TaskOutcome, str]]=..., error_msg: _Optional[str]=..., result: _Optional[bytes]=...) -> None:
        ...

class WebhookReportResultResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class Progress(_message.Message):
    __slots__ = ('task_id', 'percent', 'message')
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    PERCENT_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    percent: int
    message: str

    def __init__(self, task_id: _Optional[str]=..., percent: _Optional[int]=..., message: _Optional[str]=...) -> None:
        ...

class Welcome(_message.Message):
    __slots__ = ('session_id', 'lease_ttl', 'heartbeat_interval', 'server_version', 'min_sdk_version', 'payload_chunk_window')
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    LEASE_TTL_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_FIELD_NUMBER: _ClassVar[int]
    SERVER_VERSION_FIELD_NUMBER: _ClassVar[int]
    MIN_SDK_VERSION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_CHUNK_WINDOW_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    lease_ttl: _duration_pb2.Duration
    heartbeat_interval: _duration_pb2.Duration
    server_version: str
    min_sdk_version: str
    payload_chunk_window: int

    def __init__(self, session_id: _Optional[str]=..., lease_ttl: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., heartbeat_interval: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., server_version: _Optional[str]=..., min_sdk_version: _Optional[str]=..., payload_chunk_window: _Optional[int]=...) -> None:
        ...

class Dispatch(_message.Message):
    __slots__ = ('task', 'deadline')
    TASK_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_FIELD_NUMBER: _ClassVar[int]
    task: _task_pb2.TaskEnvelope
    deadline: _timestamp_pb2.Timestamp

    def __init__(self, task: _Optional[_Union[_task_pb2.TaskEnvelope, _Mapping[_Any, _Any]]]=..., deadline: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class PayloadAck(_message.Message):
    __slots__ = ('task_id', 'chunks')
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    CHUNKS_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    chunks: int

    def __init__(self, task_id: _Optional[str]=..., chunks: _Optional[int]=...) -> None:
        ...

class PayloadChunk(_message.Message):
    __slots__ = ('task_id', 'data', 'last', 'error')
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    LAST_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    task_id: str
    data: bytes
    last: bool
    error: str

    def __init__(self, task_id: _Optional[str]=..., data: _Optional[bytes]=..., last: _Optional[bool]=..., error: _Optional[str]=...) -> None:
        ...

class BatchDispatch(_message.Message):
    __slots__ = ('tasks', 'deadline', 'group')
    TASKS_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_FIELD_NUMBER: _ClassVar[int]
    GROUP_FIELD_NUMBER: _ClassVar[int]
    tasks: _containers.RepeatedCompositeFieldContainer[_task_pb2.TaskEnvelope]
    deadline: _timestamp_pb2.Timestamp
    group: str

    def __init__(self, tasks: _Optional[_Iterable[_Union[_task_pb2.TaskEnvelope, _Mapping[_Any, _Any]]]]=..., deadline: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., group: _Optional[str]=...) -> None:
        ...

class BatchResult(_message.Message):
    __slots__ = ('results',)
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[Result]

    def __init__(self, results: _Optional[_Iterable[_Union[Result, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class Cancel(_message.Message):
    __slots__ = ('task_id',)
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    task_id: str

    def __init__(self, task_id: _Optional[str]=...) -> None:
        ...

class Ping(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListQueuesRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListQueuesResponse(_message.Message):
    __slots__ = ('queues',)
    QUEUES_FIELD_NUMBER: _ClassVar[int]
    queues: _containers.RepeatedCompositeFieldContainer[QueueInfo]

    def __init__(self, queues: _Optional[_Iterable[_Union[QueueInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class QueueInfo(_message.Message):
    __slots__ = ('name', 'paused', 'scheduled', 'pending', 'active', 'retry', 'completed', 'archived', 'aggregating', 'blocked')
    NAME_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    SCHEDULED_FIELD_NUMBER: _ClassVar[int]
    PENDING_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_FIELD_NUMBER: _ClassVar[int]
    RETRY_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_FIELD_NUMBER: _ClassVar[int]
    ARCHIVED_FIELD_NUMBER: _ClassVar[int]
    AGGREGATING_FIELD_NUMBER: _ClassVar[int]
    BLOCKED_FIELD_NUMBER: _ClassVar[int]
    name: str
    paused: bool
    scheduled: int
    pending: int
    active: int
    retry: int
    completed: int
    archived: int
    aggregating: int
    blocked: int

    def __init__(self, name: _Optional[str]=..., paused: _Optional[bool]=..., scheduled: _Optional[int]=..., pending: _Optional[int]=..., active: _Optional[int]=..., retry: _Optional[int]=..., completed: _Optional[int]=..., archived: _Optional[int]=..., aggregating: _Optional[int]=..., blocked: _Optional[int]=...) -> None:
        ...

class PauseQueueRequest(_message.Message):
    __slots__ = ('queue',)
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    queue: str

    def __init__(self, queue: _Optional[str]=...) -> None:
        ...

class PauseQueueResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ResumeQueueRequest(_message.Message):
    __slots__ = ('queue',)
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    queue: str

    def __init__(self, queue: _Optional[str]=...) -> None:
        ...

class ResumeQueueResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class RateLimitInfo(_message.Message):
    __slots__ = ('queue', 'rate_per_sec', 'burst')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    RATE_PER_SEC_FIELD_NUMBER: _ClassVar[int]
    BURST_FIELD_NUMBER: _ClassVar[int]
    queue: str
    rate_per_sec: float
    burst: int

    def __init__(self, queue: _Optional[str]=..., rate_per_sec: _Optional[float]=..., burst: _Optional[int]=...) -> None:
        ...

class ListRateLimitsRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListRateLimitsResponse(_message.Message):
    __slots__ = ('limits',)
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    limits: _containers.RepeatedCompositeFieldContainer[RateLimitInfo]

    def __init__(self, limits: _Optional[_Iterable[_Union[RateLimitInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class SetQueueRateLimitRequest(_message.Message):
    __slots__ = ('queue', 'rate_per_sec', 'burst')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    RATE_PER_SEC_FIELD_NUMBER: _ClassVar[int]
    BURST_FIELD_NUMBER: _ClassVar[int]
    queue: str
    rate_per_sec: float
    burst: int

    def __init__(self, queue: _Optional[str]=..., rate_per_sec: _Optional[float]=..., burst: _Optional[int]=...) -> None:
        ...

class SetQueueRateLimitResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteQueueRateLimitRequest(_message.Message):
    __slots__ = ('queue',)
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    queue: str

    def __init__(self, queue: _Optional[str]=...) -> None:
        ...

class DeleteQueueRateLimitResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ConcurrencyLimitInfo(_message.Message):
    __slots__ = ('queue', 'max_active')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    MAX_ACTIVE_FIELD_NUMBER: _ClassVar[int]
    queue: str
    max_active: int

    def __init__(self, queue: _Optional[str]=..., max_active: _Optional[int]=...) -> None:
        ...

class ListConcurrencyLimitsRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListConcurrencyLimitsResponse(_message.Message):
    __slots__ = ('limits',)
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    limits: _containers.RepeatedCompositeFieldContainer[ConcurrencyLimitInfo]

    def __init__(self, limits: _Optional[_Iterable[_Union[ConcurrencyLimitInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class SetQueueConcurrencyLimitRequest(_message.Message):
    __slots__ = ('queue', 'max_active')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    MAX_ACTIVE_FIELD_NUMBER: _ClassVar[int]
    queue: str
    max_active: int

    def __init__(self, queue: _Optional[str]=..., max_active: _Optional[int]=...) -> None:
        ...

class SetQueueConcurrencyLimitResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteQueueConcurrencyLimitRequest(_message.Message):
    __slots__ = ('queue',)
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    queue: str

    def __init__(self, queue: _Optional[str]=...) -> None:
        ...

class DeleteQueueConcurrencyLimitResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class GroupConfigInfo(_message.Message):
    __slots__ = ('queue', 'group', 'max_size', 'max_delay', 'grace_period')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    GROUP_FIELD_NUMBER: _ClassVar[int]
    MAX_SIZE_FIELD_NUMBER: _ClassVar[int]
    MAX_DELAY_FIELD_NUMBER: _ClassVar[int]
    GRACE_PERIOD_FIELD_NUMBER: _ClassVar[int]
    queue: str
    group: str
    max_size: int
    max_delay: _duration_pb2.Duration
    grace_period: _duration_pb2.Duration

    def __init__(self, queue: _Optional[str]=..., group: _Optional[str]=..., max_size: _Optional[int]=..., max_delay: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., grace_period: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class ListGroupConfigsRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListGroupConfigsResponse(_message.Message):
    __slots__ = ('configs',)
    CONFIGS_FIELD_NUMBER: _ClassVar[int]
    configs: _containers.RepeatedCompositeFieldContainer[GroupConfigInfo]

    def __init__(self, configs: _Optional[_Iterable[_Union[GroupConfigInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class SetGroupConfigRequest(_message.Message):
    __slots__ = ('queue', 'group', 'max_size', 'max_delay', 'grace_period')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    GROUP_FIELD_NUMBER: _ClassVar[int]
    MAX_SIZE_FIELD_NUMBER: _ClassVar[int]
    MAX_DELAY_FIELD_NUMBER: _ClassVar[int]
    GRACE_PERIOD_FIELD_NUMBER: _ClassVar[int]
    queue: str
    group: str
    max_size: int
    max_delay: _duration_pb2.Duration
    grace_period: _duration_pb2.Duration

    def __init__(self, queue: _Optional[str]=..., group: _Optional[str]=..., max_size: _Optional[int]=..., max_delay: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., grace_period: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class SetGroupConfigResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteGroupConfigRequest(_message.Message):
    __slots__ = ('queue', 'group')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    GROUP_FIELD_NUMBER: _ClassVar[int]
    queue: str
    group: str

    def __init__(self, queue: _Optional[str]=..., group: _Optional[str]=...) -> None:
        ...

class DeleteGroupConfigResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class GetTaskPayloadRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class GetTaskPayloadResponse(_message.Message):
    __slots__ = ('data',)
    DATA_FIELD_NUMBER: _ClassVar[int]
    data: bytes

    def __init__(self, data: _Optional[bytes]=...) -> None:
        ...

class ListTasksRequest(_message.Message):
    __slots__ = ('queue', 'state', 'limit', 'page_token')
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    queue: str
    state: _task_pb2.TaskState
    limit: int
    page_token: str

    def __init__(self, queue: _Optional[str]=..., state: _Optional[_Union[_task_pb2.TaskState, str]]=..., limit: _Optional[int]=..., page_token: _Optional[str]=...) -> None:
        ...

class ListTasksResponse(_message.Message):
    __slots__ = ('tasks', 'next_page_token')
    TASKS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    tasks: _containers.RepeatedCompositeFieldContainer[TaskInfo]
    next_page_token: str

    def __init__(self, tasks: _Optional[_Iterable[_Union[TaskInfo, _Mapping[_Any, _Any]]]]=..., next_page_token: _Optional[str]=...) -> None:
        ...

class CancelTaskRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class CancelTaskResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteTaskRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class DeleteTaskResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class RunTaskRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class RunTaskResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class RescheduleTaskRequest(_message.Message):
    __slots__ = ('id', 'process_at', 'process_in')
    ID_FIELD_NUMBER: _ClassVar[int]
    PROCESS_AT_FIELD_NUMBER: _ClassVar[int]
    PROCESS_IN_FIELD_NUMBER: _ClassVar[int]
    id: str
    process_at: _timestamp_pb2.Timestamp
    process_in: _duration_pb2.Duration

    def __init__(self, id: _Optional[str]=..., process_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=..., process_in: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class RescheduleTaskResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ArchiveTaskRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class ArchiveTaskResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class BatchTasksRequest(_message.Message):
    __slots__ = ('ids',)
    IDS_FIELD_NUMBER: _ClassVar[int]
    ids: _containers.RepeatedScalarFieldContainer[str]

    def __init__(self, ids: _Optional[_Iterable[str]]=...) -> None:
        ...

class BatchTasksResponse(_message.Message):
    __slots__ = ('results',)
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[TaskActionResult]

    def __init__(self, results: _Optional[_Iterable[_Union[TaskActionResult, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class TaskActionResult(_message.Message):
    __slots__ = ('id', 'error')
    ID_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    id: str
    error: str

    def __init__(self, id: _Optional[str]=..., error: _Optional[str]=...) -> None:
        ...

class ListCronRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListCronResponse(_message.Message):
    __slots__ = ('entries',)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[CronEntry]

    def __init__(self, entries: _Optional[_Iterable[_Union[CronEntry, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class CronEntry(_message.Message):
    __slots__ = ('id', 'spec', 'task_type', 'queue', 'payload', 'content_type', 'options', 'paused', 'next_run_at')
    ID_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    TASK_TYPE_FIELD_NUMBER: _ClassVar[int]
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    CONTENT_TYPE_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    NEXT_RUN_AT_FIELD_NUMBER: _ClassVar[int]
    id: str
    spec: str
    task_type: str
    queue: str
    payload: bytes
    content_type: str
    options: _task_pb2.TaskOptions
    paused: bool
    next_run_at: _timestamp_pb2.Timestamp

    def __init__(self, id: _Optional[str]=..., spec: _Optional[str]=..., task_type: _Optional[str]=..., queue: _Optional[str]=..., payload: _Optional[bytes]=..., content_type: _Optional[str]=..., options: _Optional[_Union[_task_pb2.TaskOptions, _Mapping[_Any, _Any]]]=..., paused: _Optional[bool]=..., next_run_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class UpsertCronRequest(_message.Message):
    __slots__ = ('entry',)
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    entry: CronEntry

    def __init__(self, entry: _Optional[_Union[CronEntry, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class UpsertCronResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class PauseCronRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class PauseCronResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ResumeCronRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class ResumeCronResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteCronRequest(_message.Message):
    __slots__ = ('id',)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str

    def __init__(self, id: _Optional[str]=...) -> None:
        ...

class DeleteCronResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ClusterInfoRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ClusterInfoResponse(_message.Message):
    __slots__ = ('nodes',)
    NODES_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[NodeInfo]

    def __init__(self, nodes: _Optional[_Iterable[_Union[NodeInfo, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class NodeInfo(_message.Message):
    __slots__ = ('address', 'started_at')
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_FIELD_NUMBER: _ClassVar[int]
    address: str
    started_at: _timestamp_pb2.Timestamp

    def __init__(self, address: _Optional[str]=..., started_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class ListWorkerSessionsRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListWorkerSessionsResponse(_message.Message):
    __slots__ = ('sessions',)
    SESSIONS_FIELD_NUMBER: _ClassVar[int]
    sessions: _containers.RepeatedCompositeFieldContainer[WorkerSession]

    def __init__(self, sessions: _Optional[_Iterable[_Union[WorkerSession, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class WorkerSession(_message.Message):
    __slots__ = ('id', 'queues', 'concurrency', 'sdk_version', 'connected_at')
    ID_FIELD_NUMBER: _ClassVar[int]
    QUEUES_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_FIELD_NUMBER: _ClassVar[int]
    SDK_VERSION_FIELD_NUMBER: _ClassVar[int]
    CONNECTED_AT_FIELD_NUMBER: _ClassVar[int]
    id: str
    queues: _containers.RepeatedScalarFieldContainer[str]
    concurrency: int
    sdk_version: str
    connected_at: _timestamp_pb2.Timestamp

    def __init__(self, id: _Optional[str]=..., queues: _Optional[_Iterable[str]]=..., concurrency: _Optional[int]=..., sdk_version: _Optional[str]=..., connected_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class BrokerInfoRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class BrokerInfoResponse(_message.Message):
    __slots__ = ('driver', 'metrics')

    class MetricsEntry(_message.Message):
        __slots__ = ('key', 'value')
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str

        def __init__(self, key: _Optional[str]=..., value: _Optional[str]=...) -> None:
            ...
    DRIVER_FIELD_NUMBER: _ClassVar[int]
    METRICS_FIELD_NUMBER: _ClassVar[int]
    driver: str
    metrics: _containers.ScalarMap[str, str]

    def __init__(self, driver: _Optional[str]=..., metrics: _Optional[_Mapping[str, str]]=...) -> None:
        ...

class WatchEventsRequest(_message.Message):
    __slots__ = ('queues', 'event_types')
    QUEUES_FIELD_NUMBER: _ClassVar[int]
    EVENT_TYPES_FIELD_NUMBER: _ClassVar[int]
    queues: _containers.RepeatedScalarFieldContainer[str]
    event_types: _containers.RepeatedScalarFieldContainer[_task_pb2.TaskEventType]

    def __init__(self, queues: _Optional[_Iterable[str]]=..., event_types: _Optional[_Iterable[_Union[_task_pb2.TaskEventType, str]]]=...) -> None:
        ...

class WebhookWorker(_message.Message):
    __slots__ = ('name', 'url', 'queues', 'concurrency', 'secrets', 'batch_types', 'request_timeout', 'paused')

    class QueuesEntry(_message.Message):
        __slots__ = ('key', 'value')
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int

        def __init__(self, key: _Optional[str]=..., value: _Optional[int]=...) -> None:
            ...
    NAME_FIELD_NUMBER: _ClassVar[int]
    URL_FIELD_NUMBER: _ClassVar[int]
    QUEUES_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_FIELD_NUMBER: _ClassVar[int]
    SECRETS_FIELD_NUMBER: _ClassVar[int]
    BATCH_TYPES_FIELD_NUMBER: _ClassVar[int]
    REQUEST_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    name: str
    url: str
    queues: _containers.ScalarMap[str, int]
    concurrency: int
    secrets: _containers.RepeatedScalarFieldContainer[str]
    batch_types: _containers.RepeatedScalarFieldContainer[str]
    request_timeout: _duration_pb2.Duration
    paused: bool

    def __init__(self, name: _Optional[str]=..., url: _Optional[str]=..., queues: _Optional[_Mapping[str, int]]=..., concurrency: _Optional[int]=..., secrets: _Optional[_Iterable[str]]=..., batch_types: _Optional[_Iterable[str]]=..., request_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping[_Any, _Any]]]=..., paused: _Optional[bool]=...) -> None:
        ...

class ListWebhookWorkersRequest(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ListWebhookWorkersResponse(_message.Message):
    __slots__ = ('workers',)
    WORKERS_FIELD_NUMBER: _ClassVar[int]
    workers: _containers.RepeatedCompositeFieldContainer[WebhookWorker]

    def __init__(self, workers: _Optional[_Iterable[_Union[WebhookWorker, _Mapping[_Any, _Any]]]]=...) -> None:
        ...

class UpsertWebhookWorkerRequest(_message.Message):
    __slots__ = ('worker',)
    WORKER_FIELD_NUMBER: _ClassVar[int]
    worker: WebhookWorker

    def __init__(self, worker: _Optional[_Union[WebhookWorker, _Mapping[_Any, _Any]]]=...) -> None:
        ...

class UpsertWebhookWorkerResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class PauseWebhookWorkerRequest(_message.Message):
    __slots__ = ('name',)
    NAME_FIELD_NUMBER: _ClassVar[int]
    name: str

    def __init__(self, name: _Optional[str]=...) -> None:
        ...

class PauseWebhookWorkerResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class ResumeWebhookWorkerRequest(_message.Message):
    __slots__ = ('name',)
    NAME_FIELD_NUMBER: _ClassVar[int]
    name: str

    def __init__(self, name: _Optional[str]=...) -> None:
        ...

class ResumeWebhookWorkerResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...

class DeleteWebhookWorkerRequest(_message.Message):
    __slots__ = ('name',)
    NAME_FIELD_NUMBER: _ClassVar[int]
    name: str

    def __init__(self, name: _Optional[str]=...) -> None:
        ...

class DeleteWebhookWorkerResponse(_message.Message):
    __slots__ = ()

    def __init__(self) -> None:
        ...