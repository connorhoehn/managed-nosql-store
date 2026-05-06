# managed-nosql-store

DynamoDB-equivalent durable KV (renamed to managed-nosql-store per operator). Single-table-design semantics; layered on distributed-core for cluster + leader election + replicated log; provides PutItem/GetItem/UpdateItem/Query with TTL + 1 GSI per table. Spawned from approved spinoff proposal #1.
