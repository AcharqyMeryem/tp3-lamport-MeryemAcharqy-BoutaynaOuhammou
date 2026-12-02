package distributed;

import java.sql.*;

public class MainSimulation {

    static Connection connA;
    static Connection connB;

    public static void main(String[] args) throws Exception {
        connA = DatabaseClient.connect("replica_A");
        connB = DatabaseClient.connect("replica_B");
        ReplicaServer serverA = new ReplicaServer("A", "replica_A");
        ReplicaServer serverB = new ReplicaServer("B", "replica_B");

        etape31(serverA, serverB);
    }

    // ---------- Code de l'énoncé (3.1) ----------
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
}