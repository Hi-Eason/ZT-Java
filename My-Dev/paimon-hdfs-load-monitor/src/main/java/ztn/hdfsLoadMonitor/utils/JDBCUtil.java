package ztn.hdfsLoadMonitor.utils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * ClassName: JDBCUtil
 * Package: ztn.hdfsLoadMonitor.utils
 * Description:
 *
 * @Author zt25764
 * @Create 2024/8/13 13:30
 * @Version 1.0
 */
public class JDBCUtil {
    public static String url;
    public static String user;
    public static String password;
    public static String driver = "com.mysql.cj.jdbc.Driver";

    public static Connection getConnection() throws SQLException, ClassNotFoundException {

        url = "jdbc:mysql://10.192.112.12:3306/bigdata_data?rewriteBatchedStatements=true";
        user = "bigdata";
        password = "P_Oa95IW1MdxpybRLs";

// 本地测试
//        url = "jdbc:mysql://127.0.0.1:3306/zt25764_test_db?rewriteBatchedStatements=true";
//        user = "root";
//        password = "root";

        Class.forName(driver);
        return DriverManager.getConnection(url,user,password);
    }

    public static Connection getConnectionByArgs(String url,String user,String password) throws SQLException, ClassNotFoundException {

        Class.forName(driver);
        return DriverManager.getConnection(url,user,password);
    }

    public static void close(Statement stemt, Connection conn){
        if(stemt!=null){
            try {
                stemt.close();
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }

        if(conn!=null){
            try {
                conn.close();
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }

}
