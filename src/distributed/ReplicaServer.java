package distributed;

import java.sql.*;

public class ReplicaServer {
    private final String name;
    private final Connection conn;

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

    // Lecture sur ce serveur
    public void read() throws SQLException {
        ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM user_profile WHERE id=1");
        while (rs.next()) {
            System.out.println("[" + name + "] email = " + rs.getString("email")
                    + " | version = " + rs.getInt("version"));
        }
    }

    // Remet la donnée initiale avant chaque test
    public void reset() throws SQLException {
        conn.createStatement().executeUpdate(
                "UPDATE user_profile SET name='Alice', email='alice@mail.com', version=1 WHERE id=1");
    }
}
