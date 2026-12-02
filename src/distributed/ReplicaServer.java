package distributed;

import java.sql.*;

public class ReplicaServer {
    private final String name;
    private final Connection conn;

    // Horloge logique de Lamport (3.3)
    int lamportClock = 0;

    public int incrementClock() {
        return ++lamportClock;
    }

    public void receiveEvent(int remoteClock) {
        lamportClock = Math.max(lamportClock, remoteClock) + 1;
    }

    public ReplicaServer(String name, String database) throws SQLException {
        this.name = name;
        this.conn = DatabaseClient.connect(database);
    }

    // Mise à jour de l'email sur ce serveur
    public void updateEmail(String email) throws SQLException {
        String sql = "UPDATE user_profile SET email=?, version=version+1 WHERE id=1";
        PreparedStatement st = conn.prepareStatement(sql);
        st.setString(1, email);
        st.executeUpdate();
        System.out.println("[" + name + "] update email = " + email);
    }
    // Mise à jour avec verrou SQL : SELECT ... FOR UPDATE (3.6)
    public void updateEmailWithLock(String email) throws Exception {
        conn.setAutoCommit(false);
        conn.createStatement().executeQuery("SELECT * FROM user_profile WHERE id=1 FOR UPDATE");
        System.out.println("[" + name + "] obtient le verrou");
        Thread.sleep(500);
        updateEmail(email);
        System.out.println("[" + name + "] libère le verrou (commit)");
        conn.commit();
        conn.setAutoCommit(true);
    }

    // Lecture sur ce serveur
    public void read() throws SQLException {
        ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM user_profile WHERE id=1");
        while (rs.next()) {
            System.out.println("[" + name + "] email = " + rs.getString("email")
                    + " | version = " + rs.getInt("version"));
        }
    }
    // Lecture de l'email seul (3.7)
    public String readEmail() throws SQLException {
        ResultSet rs = conn.createStatement().executeQuery("SELECT email FROM user_profile WHERE id=1");
        return rs.next() ? rs.getString("email") : null;
    }


    public void reset() throws SQLException {
        conn.createStatement().executeUpdate(
                "UPDATE user_profile SET name='Alice', email='alice@mail.com', version=1 WHERE id=1");
        lamportClock = 0;
    }
}