package leaderboard;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import model.LeaderboardUpdate;
import javax.websocket.Session;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Only manages connections accepted by this Tomcat application. */
public final class LeaderboardSessions {
    private static final class Subscription {
        long version = -1;
        long requestedGeneration;
        boolean initialized;
        LeaderboardUpdate pending;
    }
    private static final class Client {
        final Session session;
        final SessionSender sender;
        final Map<String, Subscription> subscriptions = new HashMap<>();
        Client(Session session) { this.session = session; this.sender = new SessionSender(session); }
    }
    private final Map<Session, Client> clients = new ConcurrentHashMap<>();
    private final SnapshotClient snapshots;
    private final String serverId;
    private final Object generationLock = new Object();
    private volatile long minimumGeneration;

    public LeaderboardSessions(SnapshotClient snapshots, String serverId) {
        this.snapshots = snapshots;
        this.serverId = serverId;
    }
    public void open(Session session) {
        session.setMaxIdleTimeout(180_000);
        session.getAsyncRemote().setSendTimeout(5_000);
        clients.put(session, new Client(session));
    }
    public void close(Session session) { clients.remove(session); }

    public void message(Session session, String text) {
        Client client = clients.get(session);
        if (client == null) return;
        try {
            JsonObject json = JsonParser.parseString(text).getAsJsonObject();
            String action = json.get("action").getAsString();
            String resort = identifier(json, "resortId");
            String day = json.get("dayId").getAsString();
            if (!day.matches("[0-9]+") || Integer.parseInt(day) < 1) throw new IllegalArgumentException();
            if (Integer.parseInt(resort) < 1 || Integer.parseInt(resort) > 10) throw new IllegalArgumentException();
            Runnable fetch = null;
            synchronized (client) {
                if (action.equals("subscribe")) {
                    if (client.subscriptions.size() >= 32 && !client.subscriptions.containsKey(resort + ":" + day)) {
                        throw new IllegalArgumentException("Too many subscriptions");
                    }
                    fetch = beginSnapshot(client, resort, day);
                } else if (action.equals("unsubscribe")) {
                    client.subscriptions.remove(resort + ":" + day);
                    client.sender.send(response("unsubscribed", resort, day).toString());
                } else throw new IllegalArgumentException("Unknown action");
            }
            if (fetch != null) fetch.run();
        } catch (RuntimeException e) { error(client, "Invalid subscription request"); }
    }
    private String identifier(JsonObject json, String field) {
        String value = json.get(field).getAsString();
        if (!value.matches("[1-9][0-9]{0,8}")) throw new IllegalArgumentException("Invalid identifier");
        return value;
    }
    private JsonObject response(String type, String resort, String day) {
        JsonObject json = new JsonObject();
        json.addProperty("type", type); json.addProperty("resortId", resort); json.addProperty("dayId", day);
        json.addProperty("serverId", serverId);
        return json;
    }
    private void error(Client client, String message) {
        JsonObject json = new JsonObject(); json.addProperty("type", "error"); json.addProperty("message", message);
        client.sender.send(json.toString());
    }
    private Runnable beginSnapshot(Client client, String resort, String day) {
        String key = resort + ":" + day;
        Subscription old = client.subscriptions.get(key);
        Subscription request = new Subscription();
        request.requestedGeneration = minimumGeneration;
        if (old != null) {
            request.version = old.version;
            if (old.pending != null && old.pending.getGeneration() >= request.requestedGeneration) {
                request.pending = old.pending;
            }
        }
        client.subscriptions.put(key, request);
        return () -> snapshots.fetch(resort, day).whenComplete((snapshot, failure) ->
                acceptSnapshot(client, key, resort, day, request, snapshot, failure));
    }

    private void acceptSnapshot(Client client, String key, String resort, String day, Subscription request,
                                LeaderboardUpdate snapshot, Throwable failure) {
        boolean advanced = false;
        synchronized (client) {
            if (!current(client, key, request)) return;
            synchronized (generationLock) {
                if (failure != null || snapshot == null || !snapshot.getResortId().equals(resort)
                        || !snapshot.getDayId().equals(day) || snapshot.getGeneration() < minimumGeneration
                        || (snapshot.getGeneration() > 0 && snapshot.getVersion() < request.version)) {
                    error(client, "Leaderboard snapshot unavailable; retrying");
                    java.util.concurrent.CompletableFuture.delayedExecutor(2, java.util.concurrent.TimeUnit.SECONDS)
                            .execute(() -> {
                                Runnable fetch;
                                synchronized (client) {
                                    if (!current(client, key, request)) return;
                                    fetch = beginSnapshot(client, resort, day);
                                }
                                fetch.run();
                            });
                    return;
                }
                advanced = advanceGeneration(snapshot.getGeneration());
                request.requestedGeneration = minimumGeneration;
                client.sender.send(response("subscribed", resort, day).toString());
                JsonObject json = snapshot.toSnapshotJson();
                json.addProperty("serverId", serverId);
                client.sender.send(json.toString());
                request.version = snapshot.getVersion();
                request.initialized = true;
                if (request.pending != null) sendChange(client, request, request.pending);
                request.pending = null;
            }
        }
        if (advanced) refresh(true);
    }

    private boolean current(Client client, String key, Subscription request) {
        return clients.get(client.session) == client && client.subscriptions.get(key) == request;
    }

    public void generationObserved(long generation) {
        if (LeaderboardUpdate.isValidGeneration(generation) && advanceGeneration(generation)) {
            refresh(true);
        }
    }

    private boolean advanceGeneration(long generation) {
        synchronized (generationLock) {
            if (generation <= minimumGeneration) return false;
            minimumGeneration = generation;
            return true;
        }
    }

    public void broadcast(LeaderboardUpdate update) {
        generationObserved(update.getGeneration());
        String key = update.getResortId() + ":" + update.getDayId();
        for (Client client : clients.values()) {
            synchronized (client) {
                synchronized (generationLock) {
                    Subscription subscription = client.subscriptions.get(key);
                    if (subscription == null || update.getGeneration() < minimumGeneration) continue;
                    if (!subscription.initialized || subscription.requestedGeneration < minimumGeneration) {
                        if (subscription.pending == null || update.getVersion() > subscription.pending.getVersion()) {
                            subscription.pending = update;
                        }
                    } else sendChange(client, subscription, update);
                }
            }
        }
    }

    private void sendChange(Client client, Subscription subscription, LeaderboardUpdate update) {
        if (update.getGeneration() < minimumGeneration || update.getVersion() <= subscription.version) return;
        JsonObject json = update.isCorrection() ? update.toSnapshotJson() : update.toJson();
        if (!update.isCorrection()) {
            json.addProperty("type", "leaderboard_update");
            json.addProperty("serverTimestamp", Instant.now().toString());
        }
        json.addProperty("serverId", serverId);
        client.sender.send(json.toString());
        subscription.version = update.getVersion();
    }

    public void resynchronize() {
        refresh(false);
    }

    private void refresh(boolean onlyOlder) {
        var requests = new ArrayList<Runnable>();
        for (Client client : clients.values()) {
            synchronized (client) {
                for (var entry : new ArrayList<>(client.subscriptions.entrySet())) {
                    if (onlyOlder && entry.getValue().requestedGeneration >= minimumGeneration) continue;
                    String[] parts = entry.getKey().split(":");
                    requests.add(beginSnapshot(client, parts[0], parts[1]));
                }
            }
        }
        requests.forEach(Runnable::run);
    }

    public void heartbeat() {
        for (Client client : clients.values()) {
            if (!client.session.isOpen()) { close(client.session); continue; }
            try { client.session.getAsyncRemote().sendPing(ByteBuffer.allocate(0)); }
            catch (Exception e) { client.sender.close("Connection failed"); close(client.session); }
        }
    }
    public void shutdown() {
        for (Client client : clients.values()) client.sender.close("Server restarting; reconnect");
        clients.clear();
    }
}
