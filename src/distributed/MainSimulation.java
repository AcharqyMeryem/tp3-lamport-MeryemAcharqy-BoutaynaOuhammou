package distributed;
import java.util.Random;
import java.sql.*;

public class MainSimulation {

    static Connection connA;
    static Connection connB;

    public static void main(String[] args) throws Exception {
        connA = DatabaseClient.connect("replica_A");
        connB = DatabaseClient.connect("replica_B");
        ReplicaServer serverA = new ReplicaServer("A", "replica_A");
        ReplicaServer serverB = new ReplicaServer("B", "replica_B");

        // etape31(serverA, serverB);
        // etape31(serverA, serverB);
        //etape32(serverA, serverB);
         //etape34(serverA, serverB);
        //etape35(serverA, serverB);
        //etape36();
        etape37(serverA, serverB);
    }

    // ---------- partie (3.1) ----------
    public static void updateUserOnA() throws Exception {
        String sql = "UPDATE user_profile SET email=?, version=version+1 WHERE id=1";
        PreparedStatement st = connA.prepareStatement(sql);
        st.setString(1, "alice_new@mail.com");
        st.executeUpdate();
    }

    public static void readFromB() throws Exception {
        ResultSet rs = connB.createStatement().executeQuery(
                "SELECT * FROM user_profile WHERE id=1");
        while (rs.next()) {
            System.out.println("[B] Email répliqué : " + rs.getString("email"));
        }
    }

    // ===== 3.1 Incohérence des répliques =====
    static void etape31(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.1 Incohérence des répliques ===");
        a.reset(); b.reset();
        updateUserOnA();                       // update sur A
        System.out.println("[A] Email mis à jour : alice_new@mail.com");
        readFromB();                           // lecture immédiate sur B
    }

    // ===== 3.2 Problème de propagation =====
    static void etape32(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.2 Propagation asynchrone (toutes les 5 s) ===");
        a.reset(); b.reset();
        UpdatePropagator propagator = new UpdatePropagator(false);
        propagator.start();

        a.updateEmail("alice_new@mail.com");   // modifier la valeur sur A
        System.out.println("Lecture sur B AVANT propagation :");
        readFromB();

        Thread.sleep(6000);
        System.out.println("Lecture sur B APRÈS propagation :");
        readFromB();
        propagator.arreter();
    }

    // ===== 3.3 Ordonnancement des opérations =====
    static void etape33(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.3 Sans horloge : désordre des mises à jour ===");
        a.reset(); b.reset();
        // Deux mises à jour simultanées : A effectue MAJ 1, B effectue MAJ 2
        a.updateEmail("maj1@mail.com");
        b.updateEmail("maj2@mail.com");
        // Désordre : chaque serveur reçoit ensuite la mise à jour de l'autre
        a.updateEmail("maj2@mail.com");        // A : MAJ 1 puis MAJ 2
        b.updateEmail("maj1@mail.com");        // B : MAJ 2 puis MAJ 1 (ordre inversé)
        a.read();
        b.read();                              // divergence

        System.out.println("\n=== 3.3 Avec horloge de Lamport ===");
        a.reset(); b.reset();
        int h1 = a.incrementClock();           // MAJ 1 sur A
        a.updateEmail("maj1@mail.com");
        int h2 = b.incrementClock();           // MAJ 2 sur B
        b.updateEmail("maj2@mail.com");
        a.receiveEvent(h2);                    // A reçoit l'horloge de MAJ 2
        b.receiveEvent(h1);                    // B reçoit l'horloge de MAJ 1
        System.out.println("MAJ 1 : horloge = " + h1 + " | MAJ 2 : horloge = " + h2);

        // Appliquer d'abord l'événement le plus ancien
        // (horloge la plus petite ; à égalité, on départage par le serveur : A avant B)
        String premier = (h1 <= h2) ? "maj1@mail.com" : "maj2@mail.com";
        String dernier = (h1 <= h2) ? "maj2@mail.com" : "maj1@mail.com";
        System.out.println("Ordre appliqué sur A et B : " + premier + " puis " + dernier);
        a.updateEmail(premier);
        a.updateEmail(dernier);
        b.updateEmail(premier);
        b.updateEmail(dernier);
        a.read();
        b.read();                              // les deux répliques sont identiques
    }

    // ===== 3.4 Latence réseau =====
    static void etape34(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.4 Latence variable (0–3 s) ===");
        a.reset(); b.reset();
        UpdatePropagator propagator = new UpdatePropagator(true);
        propagator.start();

        // Plusieurs updates rapides sur A, lecture sur B après chacune
        for (int i = 1; i <= 5; i++) {
            a.updateEmail("v" + i + "@mail.com");
            Thread.sleep(500);
            b.read();
        }

        Thread.sleep(3500);
        System.out.println("État final :");
        a.read();
        b.read();
        propagator.arreter();
    }

    // ===== 3.5 Pannes et partitions =====
    static void etape35(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.5 Partition réseau ===");
        a.reset(); b.reset();
        UpdatePropagator propagator = new UpdatePropagator(false);
        propagator.start();
        a.updateEmail("avant@mail.com");
        Thread.sleep(6000);
        System.out.println("Avant la partition :");
        a.read();
        b.read();

        // Arrêter la propagation (simulate partition)
        System.out.println("\n--- PARTITION : arrêt de la propagation ---");
        propagator.arreter();

        // Plusieurs updates sur A et sur B
        a.updateEmail("A1@mail.com");
        a.updateEmail("A2@mail.com");
        b.updateEmail("B1@mail.com");
        b.updateEmail("B2@mail.com");
        System.out.println("Pendant la partition :");
        a.read();
        b.read();

        // Relancer la propagation
        System.out.println("\n--- RECONNEXION : relance de la propagation ---");
        UpdatePropagator propagator2 = new UpdatePropagator(false);
        propagator2.start();
        Thread.sleep(6000);
        System.out.println("Après la reconnexion :");
        a.read();
        b.read();
        propagator2.arreter();
    }

    // ===== 3.6 Conflits d'écriture =====
    static void etape36() throws Exception {
        ReplicaServer s1 = new ReplicaServer("Serveur 1", "replica_A");
        ReplicaServer s2 = new ReplicaServer("Serveur 2", "replica_A");

        System.out.println("=== 3.6 Sans verrou (5 exécutions) ===");
        for (int i = 1; i <= 5; i++) {
            s1.reset();
            Thread t1 = new Thread(() -> {
                try { s1.updateEmail("email1@mail.com"); } catch (Exception e) { e.printStackTrace(); }
            });
            Thread t2 = new Thread(() -> {
                try { s2.updateEmail("email2@mail.com"); } catch (Exception e) { e.printStackTrace(); }
            });
            t1.start();
            t2.start();
            t1.join();
            t2.join();
            System.out.print("Exécution " + i + " -> ");
            s1.read();
        }

        System.out.println("\n=== 3.6 Avec verrou SQL : SELECT ... FOR UPDATE ===");
        s1.reset();
        Thread t1 = new Thread(() -> {
            try { s1.updateEmailWithLock("email1@mail.com"); } catch (Exception e) { e.printStackTrace(); }
        });
        Thread t2 = new Thread(() -> {
            try { s2.updateEmailWithLock("email2@mail.com"); } catch (Exception e) { e.printStackTrace(); }
        });
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        s1.read();

        System.out.println("\n=== 3.6 Avec verrou Java : synchronized(lock) ===");
        s1.reset();
        Object lock = new Object();
        t1 = new Thread(() -> {
            synchronized (lock) {
                try { s1.updateEmail("email1@mail.com"); } catch (Exception e) { e.printStackTrace(); }
            }
        });
        t2 = new Thread(() -> {
            synchronized (lock) {
                try { s2.updateEmail("email2@mail.com"); } catch (Exception e) { e.printStackTrace(); }
            }
        });
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        s1.read();
    }

    // ===== 3.7 Cohérence éventuelle =====
    static void etape37(ReplicaServer a, ReplicaServer b) throws Exception {
        System.out.println("=== 3.7 Cohérence éventuelle : délai de convergence ===");
        a.reset(); b.reset();
        UpdatePropagator propagator = new UpdatePropagator(false);
        propagator.start();

        for (int i = 1; i <= 3; i++) {
            Thread.sleep(new Random().nextInt(5000));
            String nouvelEmail = "conv" + i + "@mail.com";
            System.out.println("\nMesure " + i + " :");

            a.updateEmail(nouvelEmail);                 // 1. Update sur A
            long debut = System.currentTimeMillis();
            System.out.print("Lecture immédiate sur B -> ");
            b.read();                                   // 2. Lecture immédiate sur B

            while (!nouvelEmail.equals(b.readEmail())) {
                Thread.sleep(100);                      // 3. Attendre la propagation
            }
            long delai = System.currentTimeMillis() - debut;
            System.out.print("Lecture sur B après " + delai + " ms -> ");
            b.read();                                   // 4. Lecture sur B
            System.out.println("Délai de convergence = " + delai + " ms");
        }
        propagator.arreter();
    }
}