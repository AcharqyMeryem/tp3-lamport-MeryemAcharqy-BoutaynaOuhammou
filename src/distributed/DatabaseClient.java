package distributed;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class DatabaseClient {
    private static final String URL = "jdbc:mysql://localhost:3306/";
    private static final String USER = "root";
    private static final String PASSWORD =
            System.getenv().getOrDefault("MYSQL_PASSWORD", "");

    public static Connection connect(String database) throws SQLException {
        return DriverManager.getConnection(URL + database, USER, PASSWORD);
    }
}