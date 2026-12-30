/**
 * HospitalPatientRecordSystem.java
 *
 * <p>Selected Problem: Hospital Patient Record System (Fair Readers-Writers Problem)
 *
 * <p>Overview: Simulates 5 nurses (concurrent readers), 2 doctors (exclusive writers),
 * and 1 medical laboratory technician (exclusive writer) accessing a shared patient record.
 * Uses a FIFO ticket queue inside the {@code PatientRecordMonitor} so multiple nurses can
 * read concurrently while doctors and MLTs receive exclusive write access without starving
 * either readers or writers.
 *
 * @author BinaryMinds
 * @version 1.0
 */

import java.util.*;

/**
 * Shared patient medical record guarded by a fair Readers-Writers monitor.
 * A FIFO arrival queue prevents writer starvation (continuous stream of readers)
 * and reader starvation (continuous stream of writers).
 */
class PatientRecord {
    private static class Request {
        final String staffId;
        final boolean isWriter;

        Request(String staffId, boolean isWriter) {
            this.staffId = staffId;
            this.isWriter = isWriter;
        }
    }

    private final String patientId;
    private String diagnosis = "Initial admission - stable";
    private String labResults = "Baseline blood panel normal";
    private int version = 1;

    private int activeReaders = 0;
    private boolean writerActive = false;
    private final Queue<Request> fifoQueue = new ArrayDeque<>();

    /**
     * Constructs a patient record with initial baseline clinical notes.
     *
     * @param patientId unique patient identifier
     */
    public PatientRecord(String patientId) {
        this.patientId = patientId;
    }

    /**
     * Acquires shared read access for a nurse in FIFO order.
     * Multiple consecutive queued readers may enter concurrently once no writer is ahead.
     *
     * @param nurseId nurse identifier
     * @throws InterruptedException if interrupted while waiting
     */
    public synchronized void startRead(String nurseId) throws InterruptedException {
        Request req = new Request(nurseId, false);
        fifoQueue.add(req);

        try {
            boolean loggedWait = false;
            while (writerActive || fifoQueue.peek() != req) {
                if (!loggedWait) {
                    System.out.println("[" + nurseId + "] WAITING to read patient record " + patientId);
                    loggedWait = true;
                }
                wait();
            }
            fifoQueue.poll();
            activeReaders++;
            System.out.println("[" + nurseId + "] READING " + patientId
                    + " (active readers: " + activeReaders + ", v" + version
                    + " | Diagnosis: " + diagnosis + " | Lab: " + labResults + ")");
            // Allow any consecutive reader now at the head of the queue to enter concurrently
            notifyAll();
        } catch (InterruptedException ex) {
            fifoQueue.remove(req);
            notifyAll();
            throw ex;
        }
    }

    /**
     * Releases shared read access for a nurse.
     *
     * @param nurseId nurse identifier
     */
    public synchronized void endRead(String nurseId) {
        activeReaders--;
        System.out.println("[" + nurseId + "] FINISHED reading (active readers: " + activeReaders + ")");
        if (activeReaders == 0) {
            notifyAll();
        }
    }

    /**
     * Acquires exclusive write access for a doctor or MLT in FIFO order.
     *
     * @param writerId doctor or MLT identifier
     * @throws InterruptedException if interrupted while waiting
     */
    public synchronized void startWrite(String writerId) throws InterruptedException {
        Request req = new Request(writerId, true);
        fifoQueue.add(req);

        try {
            boolean loggedWait = false;
            while (writerActive || activeReaders > 0 || fifoQueue.peek() != req) {
                if (!loggedWait) {
                    System.out.println("[" + writerId + "] WAITING for exclusive write on " + patientId);
                    loggedWait = true;
                }
                wait();
            }
            fifoQueue.poll();
            writerActive = true;
            System.out.println("[" + writerId + "] WRITING to " + patientId + " (exclusive lock held)");
        } catch (InterruptedException ex) {
            fifoQueue.remove(req);
            notifyAll();
            throw ex;
        }
    }

    /**
     * Updates the patient's diagnosis and prescription (invoked by doctors while holding write lock).
     *
     * @param newDiagnosis updated clinical note
     */
    public synchronized void updateDiagnosis(String newDiagnosis) {
        this.diagnosis = newDiagnosis;
        this.version++;
    }

    /**
     * Updates the patient's laboratory results (invoked by MLTs while holding write lock).
     *
     * @param newLabResults updated laboratory report
     */
    public synchronized void updateLabResults(String newLabResults) {
        this.labResults = newLabResults;
        this.version++;
    }

    /**
     * Releases exclusive write access and wakes the next queued staff member(s).
     *
     * @param writerId doctor or MLT identifier
     */
    public synchronized void endWrite(String writerId) {
        writerActive = false;
        System.out.println("[" + writerId + "] FINISHED writing (record now v" + version + ")");
        notifyAll();
    }
}

/**
 * Nurse task performing repeated concurrent reads of the patient record.
 */
class Nurse implements Runnable {
    private final String id;
    private final PatientRecord record;
    private final int visits;
    private final Random random = new Random();

    /**
     * @param id     nurse identifier
     * @param record shared patient record
     * @param visits number of monitoring reads to perform
     */
    public Nurse(String id, PatientRecord record, int visits) {
        this.id = id;
        this.record = record;
        this.visits = visits;
    }

    @Override
    public void run() {
        for (int i = 1; i <= visits; i++) {
            boolean reading = false;
            try {
                Thread.sleep(random.nextInt(100));
                record.startRead(id);
                reading = true;
                Thread.sleep(80 + random.nextInt(100));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            } finally {
                if (reading) {
                    record.endRead(id);
                }
            }
        }
    }
}

/**
 * Doctor or MLT task performing exclusive updates to the patient record.
 */
class ClinicalWriter implements Runnable {
    private final String id;
    private final boolean isDoctor;
    private final PatientRecord record;
    private final int updates;
    private final Random random = new Random();

    /**
     * @param id       doctor or MLT identifier
     * @param isDoctor true for Doctor (updates diagnosis), false for MLT (updates lab results)
     * @param record   shared patient record
     * @param updates  number of write operations to perform
     */
    public ClinicalWriter(String id, boolean isDoctor, PatientRecord record, int updates) {
        this.id = id;
        this.isDoctor = isDoctor;
        this.record = record;
        this.updates = updates;
    }

    @Override
    public void run() {
        for (int i = 1; i <= updates; i++) {
            boolean writing = false;
            try {
                Thread.sleep(40 + random.nextInt(120));
                record.startWrite(id);
                writing = true;
                Thread.sleep(100 + random.nextInt(100));
                if (isDoctor) {
                    record.updateDiagnosis("Updated by " + id + " (visit #" + i + ")");
                } else {
                    record.updateLabResults("Lab panel posted by " + id + " (batch #" + i + ")");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            } finally {
                if (writing) {
                    record.endWrite(id);
                }
            }
        }
    }
}

/**
 * Main driver simulating 5 nurses, 2 doctors, and 1 MLT accessing a shared patient record.
 */
public class HospitalPatientRecordSystem {
    /**
     * Starts 5 nurse reader threads, 2 doctor writer threads, and 1 MLT writer thread.
     *
     * @param args unused command-line arguments
     */
    public static void main(String[] args) {
        PatientRecord record = new PatientRecord("PAT-2041");
        List<Thread> staff = new ArrayList<>();

        System.out.println("=== Hospital Patient Record System (5 Nurses, 2 Doctors, 1 MLT) ===");

        for (int i = 1; i <= 5; i++) {
            staff.add(new Thread(new Nurse("Nurse-" + i, record, 2), "Nurse-" + i));
        }
        for (int i = 1; i <= 2; i++) {
            staff.add(new Thread(new ClinicalWriter("Doctor-" + i, true, record, 2), "Doctor-" + i));
        }
        staff.add(new Thread(new ClinicalWriter("MLT-1", false, record, 2), "MLT-1"));

        for (Thread t : staff) {
            t.start();
        }
        for (Thread t : staff) {
            try {
                t.join();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }

        System.out.println("=== All hospital staff record operations completed safely ===");
    }
}
