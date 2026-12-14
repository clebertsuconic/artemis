/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.tests.integration.paging;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.activemq.artemis.api.core.ActiveMQAddressFullException;
import org.apache.activemq.artemis.api.core.Message;
import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.filter.Filter;
import org.apache.activemq.artemis.core.filter.impl.FilterImpl;
import org.apache.activemq.artemis.core.paging.PagingStore;
import org.apache.activemq.artemis.core.paging.cursor.PageIterator;
import org.apache.activemq.artemis.core.paging.cursor.PagedReference;
import org.apache.activemq.artemis.core.paging.cursor.impl.PageCursorProviderTestAccessor;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.impl.AddressInfo;
import org.apache.activemq.artemis.core.server.impl.QueueImpl;
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.selector.filter.Filterable;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.utils.Wait;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SharedPageIteratorTest extends ActiveMQTestBase {

   private static final SimpleString ADDRESS = SimpleString.of("sharedPageIterator");
   private static final int PAGE_SIZE = 10 * 1024;

   private static final SimpleString OTHER = SimpleString.of("other");

   private ActiveMQServer server;
   private Queue queue;
   private PagingStore store;
   private ClientSessionFactory sf;
   private ClientSession session;

   @BeforeEach
   public void start() throws Exception {
      server = createServer(true, createDefaultInVMConfig());
      server.getAddressSettingsRepository().addMatch("#", new AddressSettings().setPageSizeBytes(PAGE_SIZE).setMaxSizeBytes(10 * PAGE_SIZE).setAddressFullMessagePolicy(AddressFullMessagePolicy.PAGE).setMaxReadPageBytes(-1).setMaxReadPageMessages(-1));
      server.start();
      server.addAddressInfo(new AddressInfo(ADDRESS).addRoutingType(RoutingType.ANYCAST));
      server.createQueue(QueueConfiguration.of(ADDRESS).setAddress(ADDRESS).setRoutingType(RoutingType.ANYCAST).setDurable(true));
      server.addAddressInfo(new AddressInfo(OTHER).addRoutingType(RoutingType.ANYCAST));
      server.createQueue(QueueConfiguration.of(OTHER).setAddress(OTHER).setRoutingType(RoutingType.ANYCAST).setDurable(true));
      queue = server.locateQueue(ADDRESS);
      store = queue.getPagingStore();
      store.startPaging();
      ServerLocator locator = addServerLocator(createInVMNonHALocator()).setBlockOnDurableSend(true);
      sf = createSessionFactory(locator);
      session = addClientSession(sf.createSession(false, true, true));
   }

   private void send(ClientSession s, String prefix, int count, String color) throws Exception {
      for (int i = 0; i < count; i++) {
         ClientMessage m = s.createMessage(true);
         m.getBodyBuffer().writeBytes(new byte[1024]);
         m.putStringProperty("id", prefix + "-" + i);
         m.putStringProperty("color", color);
         s.createProducer(ADDRESS).send(m);
      }
   }

   private List<String> drain() throws Exception {
      List<String> ids = new ArrayList<>();
      session.start();
      try (ClientConsumer consumer = session.createConsumer(ADDRESS)) {
         ClientMessage m;
         while ((m = consumer.receive(2000)) != null) {
            m.acknowledge();
            ids.add(m.getStringProperty("id"));
         }
         session.commit();
      }
      return ids;
   }

   private void waitDepaged() {
      // the queue holds as much as it may, the rest stays in the pages
      Wait.assertTrue(() -> ((QueueImpl) queue).getNumberOfReferences() > 50, 5000, 10);
      queue.flushExecutor();
   }

   private static long copies(List<String> ids, String id) {
      return ids.stream().filter(id::equals).count();
   }

   /** a filtered delete passes a message whose transaction is open, the transaction commits afterwards */
   @Test
   public void openTransactionDuringFilteredDelete() throws Exception {
      queue.pause();
      send(session, "white", 1, "white");
      ClientSession tx = addClientSession(sf.createSession(false, false, false));
      send(tx, "tx", 1, "white");
      send(session, "black", 20, "black");

      assertEquals(20, queue.deleteMatchingReferences(FilterImpl.createFilter("color='black'")));
      queue.resume();
      Wait.assertEquals(1, () -> ((QueueImpl) queue).getNumberOfReferences(), 5000, 10);
      tx.commit();

      List<String> ids = drain();
      assertEquals(1, copies(ids, "tx-0"), "copies of tx-0 in " + ids + ", messageCount=" + queue.getMessageCount());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   /** two transactions the queue already passed commit in reverse order, then a filtered delete that matches nothing */
   @Test
   public void redeliveriesDuringFilteredDelete() throws Exception {
      ClientSession tx1 = addClientSession(sf.createSession(false, false, false));
      ClientSession tx2 = addClientSession(sf.createSession(false, false, false));
      send(tx1, "tx1", 1, "white");
      send(session, "a", 25, "white");
      send(tx2, "tx2", 1, "white");
      send(session, "b", 300, "white");
      waitDepaged();
      tx2.commit();
      tx1.commit();

      assertEquals(0, queue.deleteMatchingReferences(FilterImpl.createFilter("color='none'")));

      List<String> ids = drain();
      assertEquals(1, copies(ids, "tx1-0"), "copies of tx1-0, received " + ids.size() + ", messageCount=" + queue.getMessageCount());
      assertEquals(1, copies(ids, "tx2-0"), "copies of tx2-0, received " + ids.size() + ", messageCount=" + queue.getMessageCount());
      assertEquals(327, ids.size());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   /** the queue passed an open transaction, it commits, and its message is deleted before the queue redelivers it */
   @Test
   public void deleteCommittedRedelivery() throws Exception {
      ClientSession tx = addClientSession(sf.createSession(false, false, false));
      send(tx, "tx", 1, "black");
      send(session, "white", 300, "white");
      waitDepaged();
      tx.commit();

      assertEquals(1, queue.deleteMatchingReferences(FilterImpl.createFilter("color='black'")));

      List<String> ids = drain();
      assertEquals(0, copies(ids, "tx-0"), "tx-0 was deleted but delivered, received " + ids.size() + ", messageCount=" + queue.getMessageCount());
      assertEquals(300, ids.size());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   /** a browser keeps a page in memory while a filtered delete completes it and the cleanup deletes it */
   @Test
   public void deletedPageHeldByBrowser() throws Exception {
      queue.pause();
      send(session, "gray", 1, "gray");
      send(session, "black", 100, "black");
      send(session, "white", 5, "white");
      try (PageIterator browser = queue.getPageSubscription().iterator(true)) {
         PagedReference ref = null;
         while (browser.hasNext() && (ref = browser.next()).getPagedMessage().getPageNumber() < 5) {
            continue;
         }
         assertEquals(5, ref.getPagedMessage().getPageNumber());

         long pages = store.getNumberOfPages();
         assertEquals(100, queue.deleteMatchingReferences(FilterImpl.createFilter("color='black'")));
         Wait.assertTrue(() -> {
            PageCursorProviderTestAccessor.cleanup(store.getCursorProvider());
            return store.getNumberOfPages() <= 4;
         }, 5000, 10);
         assertTrue(pages > 8);

         queue.resume();
         List<String> ids = drain();
         assertEquals(6, ids.size(), "received " + ids + ", messageCount=" + queue.getMessageCount());
      }
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   private int restartAndDrain() throws Exception {
      session.close();
      sf.close();
      server.stop();
      server.start();
      waitForServerToStart(server);
      queue = server.locateQueue(ADDRESS);
      sf = createSessionFactory(addServerLocator(createInVMNonHALocator()));
      session = addClientSession(sf.createSession(false, true, true));
      return drain().size();
   }

   /** the delete fails partway, the messages it skipped must still be delivered */
   @Test
   public void filterFailsDuringDelete() throws Exception {
      send(session, "white", 300, "white");
      send(session, "bad", 1, "bad");
      send(session, "tail", 20, "white");
      waitDepaged();
      Filter failing = new Filter() {
         @Override
         public boolean match(Message message) {
            if ("bad".equals(message.getStringProperty("color"))) {
               throw new IllegalStateException("injected");
            }
            return false;
         }

         @Override
         public boolean match(Map<String, String> map) {
            return false;
         }

         @Override
         public boolean match(Filterable filterable) {
            return false;
         }

         @Override
         public SimpleString getFilterString() {
            return SimpleString.of("failing");
         }
      };
      assertThrows(IllegalStateException.class, () -> queue.deleteMatchingReferences(failing));
      verifyAllDelivered(321);
   }

   /** a filtered move fails because the target address is full */
   @Test
   public void moveToFullAddress() throws Exception {
      server.getAddressSettingsRepository().addMatch(OTHER.toString(), new AddressSettings().setMaxSizeMessages(1).setAddressFullMessagePolicy(AddressFullMessagePolicy.FAIL));
      session.createProducer(OTHER).send(session.createMessage(true));
      send(session, "white", 300, "white");
      send(session, "black", 1, "black");
      send(session, "tail", 20, "white");
      waitDepaged();
      assertThrows(ActiveMQAddressFullException.class, () -> queue.moveReferences(FilterImpl.createFilter("color='black'"), OTHER, null));
      verifyAllDelivered(321);
   }

   private void verifyAllDelivered(int expected) throws Exception {
      int live = drain().size();
      if (live != expected) {
         long count = queue.getMessageCount();
         int afterRestart = restartAndDrain();
         assertEquals(expected, live, "messageCount=" + count + " with nothing delivered, delivered after a restart: " + afterRestart);
      }
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   /** as openTransactionDuringFilteredDelete, but the transaction rolls back */
   @Test
   public void rollbackAfterFilteredDelete() throws Exception {
      queue.pause();
      send(session, "white", 1, "white");
      ClientSession tx = addClientSession(sf.createSession(false, false, false));
      send(tx, "tx", 3, "white");
      send(session, "black", 20, "black");
      assertEquals(20, queue.deleteMatchingReferences(FilterImpl.createFilter("color='black'")));
      queue.resume();
      Wait.assertEquals(1, () -> ((QueueImpl) queue).getNumberOfReferences(), 5000, 10);
      tx.rollback();
      assertEquals(List.of("white-0"), drain());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
      Wait.assertFalse(() -> {
         PageCursorProviderTestAccessor.cleanup(store.getCursorProvider());
         return store.isPaging();
      }, 5000, 10);
   }

   /** a move limited to one message ends while the iterator holds the next redelivery */
   @Test
   public void limitedMoveWithPrefetchedRedelivery() throws Exception {
      ClientSession tx1 = addClientSession(sf.createSession(false, false, false));
      ClientSession tx2 = addClientSession(sf.createSession(false, false, false));
      ClientSession tx3 = addClientSession(sf.createSession(false, false, false));
      send(tx1, "tx1", 1, "white");
      send(session, "a", 25, "white");
      send(tx2, "tx2", 1, "red");
      send(tx3, "tx3", 1, "white");
      send(session, "b", 300, "white");
      waitDepaged();
      tx3.commit();
      tx2.commit();
      tx1.commit();
      assertEquals(1, queue.moveReferences(100, FilterImpl.createFilter("color='red'"), OTHER, false, 1, null));
      List<String> ids = drain();
      assertEquals(1, copies(ids, "tx1-0"), "copies of tx1-0, received " + ids.size() + ", messageCount=" + queue.getMessageCount());
      assertEquals(327, ids.size());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }

   /** hasNext reads ahead, remove must still remove what next returned */
   @Test
   public void removeAfterHasNext() throws Exception {
      queue.pause();
      send(session, "m", 3, "white");
      try (PageIterator iterator = queue.getPageSubscription().iterator()) {
         assertTrue(iterator.hasNext());
         PagedReference first = iterator.next();
         assertTrue(iterator.hasNext());
         assertEquals(first, iterator.removeLastElement());
         assertTrue(iterator.hasNext());
         assertEquals("m-1", iterator.next().getMessage().getStringProperty("id"));
      }
   }

   /** a transaction commits while its message is read again from the page, so the iterator gets the message twice */
   @Test
   public void redeliveryOfRemovedMessage() throws Exception {
      queue.pause();
      send(session, "m", 3, "white");
      try (PageIterator iterator = queue.getPageSubscription().iterator()) {
         PagedReference first = iterator.next();
         iterator.remove();
         PagedReference second = iterator.next();
         iterator.redeliver(first);
         iterator.redeliver(second);

         // the first one was removed in the meantime, the second one was not
         assertEquals(second, iterator.next());
         iterator.remove();
         assertEquals("m-2", iterator.next().getMessage().getStringProperty("id"));
      }
   }

   /** the expiry scan looks for the next paged message between the next and remove calls of a purge */
   @Test
   public void expiryScanDuringPurge() throws Exception {
      queue.pause();
      send(session, "m", 100, "white");
      AtomicInteger matches = new AtomicInteger();
      Filter all = new Filter() {
         @Override
         public boolean match(Message message) {
            if (matches.incrementAndGet() == 10) {
               queue.expireReferences();
               CountDownLatch scanned = new CountDownLatch(1);
               ((QueueImpl) queue).getExecutor().execute(scanned::countDown);
               try {
                  assertTrue(scanned.await(5, TimeUnit.SECONDS));
               } catch (InterruptedException e) {
                  throw new IllegalStateException(e);
               }
            }
            return true;
         }

         @Override
         public boolean match(Map<String, String> map) {
            return true;
         }

         @Override
         public boolean match(Filterable filterable) {
            return true;
         }

         @Override
         public SimpleString getFilterString() {
            return SimpleString.of("all");
         }
      };
      int removed = queue.deleteMatchingReferences(all);
      int second = queue.deleteMatchingReferences(null);
      queue.resume();
      int drained = drain().size();
      assertEquals(100, removed, "second purge removed " + second + ", then delivered " + drained + ", messageCount=" + queue.getMessageCount());
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }
}
