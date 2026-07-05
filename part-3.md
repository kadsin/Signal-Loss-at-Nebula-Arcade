# Part 3

## Notes

- A mutex is needed to prevent data races that can occur when deleting a point while clients are reading it.
- Locking during sends lets a slow client stall the whole hub, so we hold the lock only to copy the client list, then send lock-free from the snapshot.
- This code can lead to a memory leak: under load (e.g., 10,000 clients), spawning a goroutine per client can exhaust resources. We should use a worker pool pattern instead.
- We cannot hold a lock while sending messages to clients, so we should copy the data first and release the lock before performing the send operation.
- Sending to the `Send` channel may cause a panic if the channel is closed. In that case, we should use a `done` channel (or another synchronization mechanism) to handle out-of-order delivery and prevent sending on a closed channel.

## Corrected Version

```go
func (h *Hub) Broadcast(msg Message) {
	h.mux.Lock()
	clients := make([]Client, 0, len(h.clients))
	for _, c := range h.clients {
		clients = append(clients, c)
	}
	h.mux.Unlock()

	clientsCh := make(chan Client, 50)
	for i:=0; i < 50; i++ {
		go func(){
			for c := range clientsCh {
				select {
					case _,ok := <- c.Done:
						if !ok {
							continue
						}
					default:
				}

				c.Send <- msg
			}
		}()
	}

	for _, client := range clients {
		clientsCh <- client
	}
	close(clientsCh)
}

func (h *Hub) RemoveClient(id string) {
	h.mux.Lock()
	defer h.mux.Unlock()

	close(h.clients[id].Done)
	delete(h.clients, id)
}
```
