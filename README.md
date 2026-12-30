# CS1040 — Classic Concurrency Problems (Concurrency Lab 02)

Java monitor-based solutions to both classic concurrency scenarios from **CS1040 — Program Construction** Concurrency Lab II (Semester 02, Department of Computer Science and Engineering, University of Moratuwa).

## Implemented Systems

| Scenario | Classic Model | Source File | Workload |
|---|---|---|---|
| Airport Runway Management System | Dining Philosophers Variant | [`AirportRunwayManagerSystem.java`](AirportRunwayManagerSystem.java) | 5 runways, 10 airplanes (landings and takeoffs) |
| Hospital Patient Record System | Fair Readers–Writers | [`HospitalPatientRecordSystem.java`](HospitalPatientRecordSystem.java) | 5 nurses (readers), 2 doctors + 1 MLT (writers) |

## Synchronization Design

```mermaid
flowchart LR
    subgraph Airport["AirportRunwayManagerSystem"]
        A1[10 Airplanes] -->|FIFO Request| CT["ControlTower Monitor<br/>Atomic Clearance + Runway"]
        CT --> R5[5 Exclusive Runways]
    end
    subgraph Hospital["HospitalPatientRecordSystem"]
        N5[5 Nurses] -->|Shared Read| PR["PatientRecord Monitor<br/>FIFO Turnstile Queue"]
        W3[2 Doctors + 1 MLT] -->|Exclusive Write| PR
    end
```

### Liveness and Safety Guarantees

- **Airport Runway Management System:**
  - *Mutual exclusion:* Every `Runway` tracks its current flight and rejects concurrent occupancy.
  - *Deadlock freedom:* Tower clearance and a free runway are acquired atomically inside a single `synchronized` monitor (`ControlTower.requestRunway`), eliminating hold-and-wait and circular wait.
  - *Starvation freedom:* A strict FIFO `waitingQueue` guarantees every waiting airplane is served in arrival order.
- **Hospital Patient Record System:**
  - *Reader concurrency:* Consecutive nurses at the head of the FIFO queue enter simultaneously once no writer is active (`activeReaders` increments and notifies the next queued reader).
  - *Writer exclusivity:* Doctors and MLTs wait until `activeReaders == 0 && !writerActive` before updating diagnosis or lab results.
  - *Starvation freedom:* New nurses queue behind any waiting doctor or MLT in `fifoQueue`, and waiting writers yield to earlier queued readers, preventing both writer starvation and reader starvation.

## Build and Run

Requires JDK 17 or later:

```bash
javac -d out AirportRunwayManagerSystem.java HospitalPatientRecordSystem.java

java -cp out AirportRunwayManagerSystem
java -cp out HospitalPatientRecordSystem
```
