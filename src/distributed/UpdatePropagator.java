package distributed;

import java.sql.*;
import java.util.Random;

public class UpdatePropagator extends Thread {
    private final Connection connA;
    private final Connection connB;
    private final boolean latenceVariable;   // false : 5 s (3.2) ; true : 0–3 s (3.4)
    private volatile boolean actif = true;   // remplace stop() (3.5)

    public UpdatePropagator(boolean latenceVariable) throws SQLException {
        this.connA = DatabaseClient.connect("replica_A");
        this.connB = DatabaseClient.connect("replica_B");
        this.latenceVariable = latenceVariable;
    }

    @Override
    public void run() {
        while (actif) {
            try {
                if (latenceVariable) {
                    int latency = new Random().nextInt(3000); // 0–3 sec
                    Thread.sleep(latency);
                } else {
                    Thread.sleep(5000); // propagation toutes les 5 sec (latence)
                }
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