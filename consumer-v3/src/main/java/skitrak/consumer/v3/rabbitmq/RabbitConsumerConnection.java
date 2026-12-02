package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

/** Supplies exclusive channels from a replaceable, manually recovered AMQP connection. */
public final class RabbitConsumerConnection {
    private final ConnectionFactory factory;
    private final Object connectLock = new Object();
    private volatile boolean closed;
    private volatile Connection connection;

    public RabbitConsumerConnection(ConnectionFactory factory) {
        this.factory = factory.clone();
        this.factory.setAutomaticRecoveryEnabled(false);
    }

    public Channel openChannel() throws IOException, TimeoutException {
        Connection current;
        synchronized (connectLock) {
            if (closed) throw new IOException("Consumer transport is closed");
            current = connection;
            if (current == null || !current.isOpen()) {
                current = factory.newConnection("skitrak-consumer-v3");
                connection = current;
                if (closed) {
                    current.abort(100);
                    throw new IOException("Consumer transport closed during reconnect");
                }
            }
        }
        return current.createChannel();
    }

    /** Close initiation never waits for a connection attempt or a channel RPC. */
    public void requestClose() {
        closed = true;
        Connection current = connection;
        if (current != null) {
            Thread cleanup = new Thread(() -> current.abort(100), "consumer-v3-rabbit-close");
            cleanup.setDaemon(true);
            cleanup.start();
        }
    }
}
