# Queue adapters

Implement `QueueDriver` once per broker. The framework deliberately keeps the interface small so adapters can sit on top of SQS, RabbitMQ, Azure Service Bus, Redis, a database queue, or an HTTP queue service.

## Required behaviour

| Method | Required adapter behaviour |
| --- | --- |
| `enqueueMessage` | Publish the envelope to the named queue and return its broker message ID and first visibility time. Honour delay and dead-letter options when the broker supports them. |
| `receiveMessages` | Receive at most `maxMessages` from exactly the requested queue. Supply a receipt handle and the current approximate receive count for every message. |
| `deleteMessage` | Acknowledge the exact receipt handle after a terminal state is persisted. |
| `changeMessageVisibility` | Extend or defer the visibility of the exact receipt handle for a retry. |

`visibilityExpiresAt` should be `null` when the broker cannot provide it. `approximateReceiveCount` must be a positive safe integer for the current delivery. The dispatcher uses it to enforce retry limits.

Use the broker's redrive or dead-letter policy for malformed envelopes. Dispatch rejects them before processing or acknowledgement.

## Adapter sketch

```ts
class BrokerQueueDriver implements QueueDriver {
  public async receiveMessages(input: {
    maxMessages: number
    queueName: string
    visibilityTimeoutSeconds?: number
  }): Promise<QueueMessage[]> {
    const responses = await broker.receive(input)

    return responses.map((response) => ({
      body: response.body,
      delivery: {
        approximateReceiveCount: response.receiveCount,
        messageId: response.id,
        queueName: input.queueName,
        visibilityExpiresAt: response.visibilityExpiresAt,
      },
      receiptHandle: response.receiptHandle,
    }))
  }
}
```

Avoid acknowledging inside a processor. Only `JobDispatcher` should call `deleteMessage`, after the terminal state has been persisted.

## Testing an adapter

Test the adapter independently against the broker's emulator or test namespace. Verify that receive counts increase on redelivery, visibility changes target the receipt handle rather than message ID, and deleting a message prevents further delivery. The framework tests use an in-memory queue double for fast lifecycle tests.
