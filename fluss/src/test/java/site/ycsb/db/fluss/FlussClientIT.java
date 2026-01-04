package site.ycsb.db.fluss;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.StringByteIterator;
import site.ycsb.db.FlussClient;
import site.ycsb.workloads.CoreWorkload;

import java.util.HashMap;
import java.util.Properties;
import java.util.Set;

import static org.junit.Assert.assertEquals;

public class FlussClientIT {

  private DB db;

  private final static HashMap<String, ByteIterator> MOCK_DATA;
  private final static String MOCK_TABLE = "ycsb";
  private final static String FIELD_PREFIX = CoreWorkload.FIELD_NAME_PREFIX_DEFAULT;

  static {
    MOCK_DATA = new HashMap<>(10);
    for (int i = 1; i <= 10; i++) {
      MOCK_DATA.put(FIELD_PREFIX + i, new StringByteIterator("value" + i));
    }
  }

  @Before
  public void setUp() throws DBException {
    final Properties props = new Properties();
    props.put("fluss.bootstrap.servers", "localhost:9123");
    db = new FlussClient();
    db.setProperties(props);
    db.init();
    for (int i = 0; i < 16; i++) {
      db.insert(MOCK_TABLE, Integer.toString(i), MOCK_DATA);
    }
  }
  @After
  public void tearDown() throws DBException {
    db.cleanup();
  }


  @Test
  public void testInsert() {
    final Status result = db.insert(MOCK_TABLE, "0", MOCK_DATA);
    assertEquals(Status.OK, result);
  }

  /**
   * Test of delete method, of class ElasticsearchClient.
   */
  @Test
  public void testDelete() {
    final Status result = db.delete(MOCK_TABLE, "1");
    assertEquals(Status.OK, result);
  }

  @Test
  public void testRead() {
    final Set<String> fields = MOCK_DATA.keySet();
    final HashMap<String, ByteIterator> resultParam = new HashMap<>(10);
    final Status result = db.read(MOCK_TABLE, "1", fields, resultParam);
    assertEquals(Status.OK, result);
  }

  @Test
  public void testUpdate() {
    final HashMap<String, ByteIterator> newValues = new HashMap<>(10);

    for (int i = 1; i <= 10; i++) {
      newValues.put(FIELD_PREFIX + i, new StringByteIterator("newvalue" + i));
    }

    final Status updateResult = db.update(MOCK_TABLE, "1", newValues);
    assertEquals(Status.OK, updateResult);

    // validate that the values changed
    final HashMap<String, ByteIterator> resultParam = new HashMap<>(10);
    final Status readResult = db.read(MOCK_TABLE, "1", MOCK_DATA.keySet(), resultParam);
    assertEquals(Status.OK, readResult);

    for (int i = 1; i <= 10; i++) {
      assertEquals("newvalue" + i, resultParam.get(FIELD_PREFIX + i).toString());
    }

  }
}
