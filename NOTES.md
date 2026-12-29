# Notes

Team: Aziza Ikhsanova (solo)

**How to run my image:**

```bash
IMAGE=ghcr.io/aziza200767593059/cdc-lab2:<commit SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

The image runs `python3 node.py` on port 8000. It reads `NODE_ID` and `PEERS` from the environment, like in
`compose.yml`. All data is kept in memory. `./test.sh` builds the image and runs all tests (Parts 1 to 6).

**One design decision and why:**

All messages between nodes (chat messages, store versions, transfers and snapshot markers) go through one
outgoing FIFO queue per peer. A background thread sends the queue in order with `POST /internal`, with a
1 second timeout, and retries until the peer answers. Every message has a sequence number per channel, so the
receiver drops duplicates (a retry after a timeout can arrive twice). This gives exactly-once, in-order delivery
on every channel, also during network cuts. I chose this because three parts need it: Part 1 needs every
message exactly once, Part 3 needs messages from one sender in order (so "how many messages from node X"
really means "the first N messages from X"), and the Chandy-Lamport snapshot in Part 6 only works on FIFO
channels (a marker must not overtake a transfer that was sent before it). The client always gets its answer
at once, because sending happens in the background.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The bug: when a node received a message from a peer, it saved the message's sequence number as "done" *before*
processing it. If processing failed (for example, a message with a missing field), the receiver answered with an
error, the sender retried, and the receiver dropped the retry as a duplicate. So the message was lost, which breaks
"every message exactly once". Worse, a broken chat message stayed in the waiting list, so every later chat message
crashed too.

How I found it: the tests passed, but while writing these notes I read `receive()` again and asked what happens
if processing throws an exception. I checked it by hand: I sent node-b a chat message without `seen` on
`/internal`, then the same message with `seen`. The second one was answered with 200, but `/log` stayed empty.

The fix: save the sequence number only after the message was processed, check that a chat message is complete
before it goes into the waiting list, and answer 400 to a broken message so the sender retries. After the fix the
retry shows up in `/log`, and all tests still pass.
Commit: https://github.com/aziza200767593059/cdc-lab2/commit/3bdacb0204b3608e91ec5b816c35e3346d094b56
