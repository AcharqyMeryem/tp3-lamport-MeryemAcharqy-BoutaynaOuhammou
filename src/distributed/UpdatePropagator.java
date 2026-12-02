package distributed;

import java.sql.*;

public class UpdatePropagator extends Thread {
    private final Connection connA;
    private final Connection connB;
    private volatile boolean actif = true;   // remplace stop() (3.5)

    public UpdatePropagator() throws SQLException {
        this.connA = DatabaseClient.connect("replica_A");
        this.connB = DatabaseClient.connect("replica_B");
    }

    @Override
    public void run() {
        while (actif) {
            try {
                Thread.sleep(5000); // propagation toutes les 5 sec (latence)
                if (actif) propagate();
            } catch (Exception e) {}
        }
    }

    // Arrêt de la propagation (Thread.stop() n'est plus utilisable en Java récent)
    public void arreter() {
        actif = false;
        interrupt();
    }

    private void propagate() throws Exception {
        System.out.println("Propagation vers B...");
        // copier la ligne de A vers B
        ResultSet rs = connA.createStatement()
                .executeQuery("SELECT * FROM user_profile WHERE id=1");

        if (rs.next()) {
            PreparedStatement st = connB.prepareStatement(
                    "UPDATE user_profile SET name=?, email=?, version=? WHERE id=1"
            );
            st.setString(1, rs.getString("name"));
            st.setString(2, rs.getString("email"));
            st.setInt(3, rs.getInt("version"));
            st.executeUpdate();
        }
    }
}