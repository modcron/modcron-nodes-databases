// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeMemory;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The node's host as it is, except that one of the node's asks "is the message still mine?" (a grow
 * of nothing) is answered as a server answers it once the stop wait of a deploy or stop has ended.
 */
final class StandInMemory {
  private StandInMemory() {}

  @SuppressWarnings("unchecked")
  static <C extends Record> NodeHost<C> answering(NodeHost<C> host, int ask, Throwable answer) {
    AtomicInteger asked = new AtomicInteger();
    return (NodeHost<C>)
        standIn(
            NodeHost.class,
            host,
            (method, args, real) ->
                method.getName().equals("memory")
                    ? nested(
                        NodeMemory.class,
                        real,
                        (reserve, a, lease) ->
                            reserve.getName().equals("reserve")
                                ? nested(
                                    MemoryLease.class,
                                    lease,
                                    (grow, bytes, result) -> {
                                      if (grow.getName().equals("grow") && (long) bytes[0] == 0 && asked.incrementAndGet() == ask) throw answer;
                                      return result.get();
                                    })
                                : lease.get())
                    : real.get());
  }

  private interface Real {
    Object get() throws Throwable;
  }

  private interface Answer {
    Object to(Method method, Object[] args, Real real) throws Throwable;
  }

  private static <T> T standIn(Class<T> type, Object target, Answer answer) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> answer.to(method, args, () -> call(method, target, args))));
  }

  /** A stand-in for what the real object's method returns. */
  private static <T> T nested(Class<T> type, Real real, Answer answer) throws Throwable {
    return standIn(type, real.get(), answer);
  }

  private static Object call(Method method, Object target, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
