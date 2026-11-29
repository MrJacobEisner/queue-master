# Sock Shop Queue Master

Queue Master consumes the shipment tasks published by the Shipping service.
It logs each shipment and acknowledges it after processing. It rejects
malformed JSON without requeueing. The service reconnects after a broker outage.

It declares the non-durable `shipping-task` queue and binds it to the durable
`shipping-task-exchange` topic exchange with routing key `shipping-task`.
Publishing via RabbitMQ's default exchange with the same routing key also works.

`GET /health` returns health for Queue Master and RabbitMQ. The HTTP status stays
200 when the RabbitMQ entry reports `err`. `GET /prometheus` exposes broker
connectivity and the acknowledged and rejected task counts.

The container listens on port 80. Set `PORT` or pass `--port=<number>` to change
it. When run directly, the binary defaults to port 8080. Set `AMQP_URL` to
override the default `amqp://guest:guest@rabbitmq:5672/%2f`.

## Build and test

```sh
GROUP=local COMMIT=dev ./scripts/build.sh
python3 -m venv /tmp/queue-master-test
source /tmp/queue-master-test/bin/activate
pip install pika==1.3.2
./test/component.sh local/queue-master:dev
```

The component test starts an isolated broker and worker, checks both routing
paths, drains a burst of 500 tasks, and verifies recovery after a broker restart.
