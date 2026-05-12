export const KAFKA_TOPICS = {
  WORKFLOW_STARTED: "workflow.started",
  TASK_QUEUED: "task.queued",
  TASK_STARTED: "task.started",
  TASK_COMPLETED: "task.completed",
  TASK_FAILED: "task.failed",
  TASK_DLQ: "task.dlq",
  WORKFLOW_COMPLETED: "workflow.completed",
  WORKFLOW_FAILED: "workflow.failed",
} as const;

export type KafkaTopicName = (typeof KAFKA_TOPICS)[keyof typeof KAFKA_TOPICS];

export const ALL_KAFKA_TOPICS: KafkaTopicName[] = [
  KAFKA_TOPICS.WORKFLOW_STARTED,
  KAFKA_TOPICS.TASK_QUEUED,
  KAFKA_TOPICS.TASK_STARTED,
  KAFKA_TOPICS.TASK_COMPLETED,
  KAFKA_TOPICS.TASK_FAILED,
  KAFKA_TOPICS.TASK_DLQ,
  KAFKA_TOPICS.WORKFLOW_COMPLETED,
  KAFKA_TOPICS.WORKFLOW_FAILED,
];
