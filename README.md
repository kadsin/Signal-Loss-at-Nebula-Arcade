## Assumptions

Following the discussion in the first meeting, I clearly documented in each section where I used AI and what it contributed.

For Part 1, I assumed we need a system that is scalable and capable of handling a high number of transactions, so I designed it to be close to a production-grade system and focused on addressing potential failure points.

For Part 2, I assumed the goal was to keep things simple and abstract from real-world tools, so I implemented the system using components like a queue (Kafka-like), a cache (Redis-like), and a relational indexed database, and integrated them into the main services.

For Part 3, I assumed that broadcasting could either wait or run in a goroutine, so I kept the process running until the clients iteration finished.

## More Time

If I had more time, I would implement Part 2 according to the more robust design from Part 1 and further refine Part 1 since it impacts the overall system. I would also test edge cases in Part 3 more thoroughly. Additionally, I would explore the AI moderation service in more depth to handle a wider range of scenarios.
