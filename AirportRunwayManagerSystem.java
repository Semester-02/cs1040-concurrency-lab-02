/**
 * AirportRunwayManagerSystem.java
 *
 * <p>Selected Problem: Airport Runway Management System (Dining Philosophers Variant)
 *
 * <p>Overview: Simulates an international airport with 5 shared runways and a central
 * control tower managing 10 concurrent airplanes performing landing and takeoff operations.
 * To prevent deadlock (all airplanes holding clearance while waiting for runways),
 * starvation (an airplane waiting indefinitely), and collisions (two airplanes on one runway),
 * all runway and tower clearance allocations are coordinated atomically through a FIFO
 * monitor in {@code ControlTower}.
 *
 * @author BinaryMinds
 * @version 1.0
 */

import java.util.*;

/**
 * Represents a single physical airport runway with tracked occupancy.
 */
class Runway {
    private final int runwayId;
    private String currentFlight;

    /**
     * Constructs an unoccupied runway.
     *
     * @param runwayId 1-based runway identifier
     */
    public Runway(int runwayId) {
        this.runwayId = runwayId;
        this.currentFlight = null;
    }

    /** @return runway identifier */
    public int getRunwayId() {
        return runwayId;
    }

    /** @return true if no airplane is currently using this runway */
    public boolean isFree() {
        return currentFlight == null;
    }

    /**
     * Assigns an airplane to this runway.
     *
     * @param flightId airplane identifier
     */
    public void occupy(String flightId) {
        if (currentFlight != null) {
            throw new IllegalStateException("Collision detected on Runway-" + runwayId
                    + " between " + currentFlight + " and " + flightId);
        }
        currentFlight = flightId;
    }

    /** Clears this runway after landing or takeoff completes. */
    public void vacate() {
        currentFlight = null;
    }
}

/**
 * Central air traffic control monitor coordinating tower clearance and runway allocation.
 * Uses a strict FIFO wait queue and atomic acquisition of both clearance and a free runway
 * to guarantee mutual exclusion, deadlock freedom, and starvation freedom.
 */
class ControlTower {
    private final List<Runway> runways;
    private final Queue<String> waitingQueue = new ArrayDeque<>();

    /**
     * Creates a control tower managing the specified number of runways.
     *
     * @param runwayCount total number of airport runways
     */
    public ControlTower(int runwayCount) {
        this.runways = new ArrayList<>();
        for (int i = 1; i <= runwayCount; i++) {
            runways.add(new Runway(i));
        }
    }

    /**
     * Atomically grants tower clearance together with an available runway in FIFO order.
     * Because clearance and runway allocation are acquired as a single atomic unit,
     * circular wait (deadlock) cannot occur.
     *
     * @param flightId  requesting airplane identifier
     * @param operation "LANDING" or "TAKEOFF"
     * @return exclusively assigned {@link Runway}
     * @throws InterruptedException if interrupted while waiting
     */
    public synchronized Runway requestRunway(String flightId, String operation)
            throws InterruptedException {
        System.out.println("[" + flightId + "] Requesting clearance and runway for " + operation);
        waitingQueue.add(flightId);

        try {
            boolean loggedWait = false;
            Runway freeRunway = findFreeRunway();
            while (!flightId.equals(waitingQueue.peek()) || freeRunway == null) {
                if (!loggedWait) {
                    System.out.println("[" + flightId + "] Waiting in tower queue (position "
                            + queuePosition(flightId) + ")");
                    loggedWait = true;
                }
                wait();
                freeRunway = findFreeRunway();
            }

            waitingQueue.poll();
            freeRunway.occupy(flightId);
            System.out.println("[" + flightId + "] GRANTED tower clearance + Runway-"
                    + freeRunway.getRunwayId() + " for " + operation);
            // Wake next waiting plane in case another runway is also free
            notifyAll();
            return freeRunway;
        } catch (InterruptedException ex) {
            waitingQueue.remove(flightId);
            notifyAll();
            throw ex;
        }
    }

    /**
     * Releases a runway and notifies waiting airplanes.
     *
     * @param flightId releasing airplane identifier
     * @param runway   runway being vacated
     */
    public synchronized void releaseRunway(String flightId, Runway runway) {
        runway.vacate();
        System.out.println("[" + flightId + "] RELEASED Runway-" + runway.getRunwayId());
        notifyAll();
    }

    /** @return first free runway, or null if all runways are occupied */
    private Runway findFreeRunway() {
        for (Runway r : runways) {
            if (r.isFree()) {
                return r;
            }
        }
        return null;
    }

    /**
     * Computes 1-based queue position for logging.
     *
     * @param flightId airplane identifier
     * @return 1-based queue index
     */
    private int queuePosition(String flightId) {
        int pos = 1;
        for (String id : waitingQueue) {
            if (id.equals(flightId)) {
                return pos;
            }
            pos++;
        }
        return -1;
    }
}

/**
 * Runnable airplane task requesting clearance, executing landing/takeoff, and vacating the runway.
 */
class Airplane implements Runnable {
    private final String flightId;
    private final String operation;
    private final ControlTower tower;
    private final Random random = new Random();

    /**
     * Constructs an airplane simulation task.
     *
     * @param flightId  unique flight code
     * @param operation "LANDING" or "TAKEOFF"
     * @param tower     shared airport control tower
     */
    public Airplane(String flightId, String operation, ControlTower tower) {
        this.flightId = flightId;
        this.operation = operation;
        this.tower = tower;
    }

    @Override
    public void run() {
        Runway assigned = null;
        try {
            // Stagger arrival slightly to simulate realistic traffic bursts
            Thread.sleep(random.nextInt(120));
            assigned = tower.requestRunway(flightId, operation);
            System.out.println("[" + flightId + "] USING Runway-" + assigned.getRunwayId()
                    + " (" + operation + " in progress)");
            Thread.sleep(150 + random.nextInt(200));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            if (assigned != null) {
                tower.releaseRunway(flightId, assigned);
            }
        }
    }
}

/**
 * Main entry point simulating 10 airplanes sharing 5 airport runways.
 */
public class AirportRunwayManagerSystem {
    /**
     * Launches 10 airplane threads (5 landings, 5 takeoffs) coordinated by a 5-runway control tower.
     *
     * @param args unused command-line arguments
     */
    public static void main(String[] args) {
        final int runwayCount = 5;
        final int airplaneCount = 10;
        ControlTower tower = new ControlTower(runwayCount);

        System.out.println("=== Airport Runway Management System ("
                + runwayCount + " Runways, " + airplaneCount + " Airplanes) ===");

        List<Thread> flights = new ArrayList<>();
        for (int i = 1; i <= airplaneCount; i++) {
            String flightId = String.format("FL-%02d", i);
            String op = (i % 2 == 0) ? "TAKEOFF" : "LANDING";
            Thread t = new Thread(new Airplane(flightId, op, tower), flightId);
            flights.add(t);
            t.start();
        }

        for (Thread t : flights) {
            try {
                t.join();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }

        System.out.println("=== All " + airplaneCount + " airplanes completed safely ===");
    }
}
