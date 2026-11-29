# ReliableNet

An interactive, local ARQ protocol laboratory for Stop-and-Wait, Go-Back-N, and Selective Repeat. It models packets, ACKs, timers, channel loss, corruption, receiver behavior, and retransmission on a deterministic simulated clock. The interface needs no package installation; the simulator uses Python's standard library.

## Run it

Requires Python 3.10+. On Windows, run `run.ps1` (or `python server.py`) and open [http://127.0.0.1:8765](http://127.0.0.1:8765). Stop the server with Ctrl+C. The server binds to localhost only.

## Use it

Choose a protocol, enter a UTF-8 message, configure payload size, window, delay, timeout, and channel error probabilities, then choose **Run simulation**. The timeline animates the actual engine event log. **Step** advances one event, **Compare protocols** runs all three protocols with the same configuration and seed, and the metrics panel reports computed results. Sequence-space constraints are checked before a run.

## Protocols

* **Stop-and-Wait:** one outstanding packet; alternating sequence number; timer, ACK, and retry.
* **Go-Back-N:** cumulative ACKs; receiver discards out-of-order frames; timeout resends outstanding frames. Sender window must be at most sequence-space size minus one.
* **Selective Repeat:** per-packet ACK and timer; receiver buffers in-window out-of-order frames; only timed-out frames are resent. Window must be at most half the sequence space.

```mermaid
sequenceDiagram
  participant S as Sender
  participant C as Unreliable channel
  participant R as Receiver
  S->>C: Data(seq, payload, checksum)
  alt loss or corruption
    C--xR: Dropped or invalid frame
    Note over S: Timer expires; protocol-specific retry
  else delivered
    C->>R: Data frame
    R->>C: ACK (cumulative or individual)
    C->>S: ACK
  end
```

```mermaid
flowchart LR
  UI[Browser UI] -->|HTTP JSON| API[Local Python server]
  API --> Engine[Deterministic event simulator]
  Engine --> Channel[Seeded unreliable channel]
  Engine --> Protocols[Stop-and-Wait / GBN / SR]
  Engine --> Events[Events and computed metrics]
  Events --> UI
```

## Metrics

Throughput is delivered UTF-8 payload bits divided by simulated completion time (bits/tick). Delivery ratio is uniquely delivered original data packets over original packets. Retransmission rate is retransmitted data transmissions over all data transmissions. Timeouts, ACK counts, transmissions, and duration come from simulation events. These are model results, not real network benchmarks.

## Limitations

This is an educational discrete-event model, not a TCP implementation and it does not send UDP traffic. Delay is a fixed one-way channel delay; packet and ACK outcomes use one seeded random stream. The additive checksum is intentionally simplified. There is no experiment database or real-time socket demonstration in this starter build.

## Syllabus coverage

The simulator demonstrates transport reliability, sequence numbers, acknowledgements, timeout recovery, error detection, flow control through windows, ordered delivery, and the differences between connection-oriented ARQ behavior and datagram-style unreliable channels. Stop-and-Wait, Go-Back-N, and Selective Repeat are the implemented focus.

## API

* `GET /api/health`
* `POST /api/simulations` with a configuration JSON object
* `POST /api/simulations/compare` with a shared configuration

No database, external service, or frontend build step is required.
