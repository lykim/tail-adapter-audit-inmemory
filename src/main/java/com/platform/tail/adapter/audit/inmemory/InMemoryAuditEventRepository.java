package com.platform.tail.adapter.audit.inmemory;

import com.platform.tail.core.audit.application.query.AuditTrailFilter;
import com.platform.tail.core.audit.application.query.AuditTrailSortField;
import com.platform.tail.core.audit.domain.ActorInfo;
import com.platform.tail.core.audit.domain.AuditEvent;
import com.platform.tail.core.audit.outport.AuditEventRepository;
import com.platform.tail.core.shared.query.PageRequest;
import com.platform.tail.core.shared.query.PageResult;
import com.platform.tail.core.shared.query.SortDirection;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.TypeAdapter;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;

import java.io.IOException;
import java.lang.reflect.Type;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

public final class InMemoryAuditEventRepository implements AuditEventRepository {

  private static final Logger LOG = Logger.getLogger(InMemoryAuditEventRepository.class.getName());
  private static final Type MAP_TYPE = new TypeToken<Map<String, Object>>() {}.getType();

  private final List<AuditEvent> events = Collections.synchronizedList(new ArrayList<>());
  private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
    Thread t = new Thread(r, "audit-logger");
    t.setDaemon(true);
    return t;
  });
  private final Gson gson;
  private final Gson prettyGson;

  public InMemoryAuditEventRepository() {
    this.gson = createGson();
    this.prettyGson = createPrettyGson();
  }

  private Gson createGson() {
    return new GsonBuilder()
        .registerTypeAdapter(Instant.class, new InstantTypeAdapter())
        .registerTypeAdapter(UUID.class, new UuidTypeAdapter())
        .excludeFieldsWithModifiers() // Include private fields
        .create();
  }

  private Gson createPrettyGson() {
    return new GsonBuilder()
        .registerTypeAdapter(Instant.class, new InstantTypeAdapter())
        .registerTypeAdapter(UUID.class, new UuidTypeAdapter())
        .excludeFieldsWithModifiers() // Include private fields
        .serializeNulls()
        .setPrettyPrinting()
        .create();
  }

  public void seedSampleData(
      String platformOrgId,
      List<String> merchantOrgIds,
      List<String> agentOrgIds,
      List<String> userIds,
      List<String> playerIds
  ) {
    LOG.info("[seed] Generating 60 sample audit events...");

    Instant baseTime = Instant.now().minus(30, ChronoUnit.DAYS);
    int eventCount = 0;

    ActorInfo platformAdmin = new ActorInfo(
        "00000000-0000-0000-0000-000000000010", "admin",
        "PLATFORM", platformOrgId, "ADMIN"
    );

    ActorInfo platformOperator = new ActorInfo(
        "00000000-0000-0000-0000-000000000011", "platform.operator",
        "PLATFORM", platformOrgId, "OPERATOR"
    );

    for (int i = 0; i < 15 && i < merchantOrgIds.size(); i++) {
      String merchantId = merchantOrgIds.get(i);
      events.add(new AuditEvent(
          platformAdmin, "CREATED", "Organization", merchantId,
          null,
          Map.of("type", "MERCHANT", "name", "Merchant " + (i + 1), "code", "MCH-" + (i + 1), "status", "ACTIVE"),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));
    }

    for (int i = 0; i < 20 && i < agentOrgIds.size(); i++) {
      String agentId = agentOrgIds.get(i);
      String parentMerchantId = merchantOrgIds.get(i % merchantOrgIds.size());
      events.add(new AuditEvent(
          platformAdmin, "CREATED", "Organization", agentId,
          null,
          Map.of("type", "AGENT", "name", "Agent " + (i + 1), "parentOrganizationId", parentMerchantId, "status", "ACTIVE"),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));
    }

    for (int i = 0; i < 10 && i < userIds.size(); i++) {
      String userId = userIds.get(i);
      events.add(new AuditEvent(
          platformAdmin, "CREATED", "User", userId,
          null,
          Map.of("username", "user" + (i + 1), "status", "ACTIVE", "membershipCount", 1),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));
    }

    for (int i = 0; i < 5 && i < playerIds.size(); i++) {
      String playerId = playerIds.get(i);
      String merchantId = merchantOrgIds.get(i % merchantOrgIds.size());

      ActorInfo merchantAdmin = new ActorInfo(
          userIds.get(i % userIds.size()), "merchant.admin" + (i + 1),
          "MERCHANT", merchantId, "ADMIN"
      );

      events.add(new AuditEvent(
          merchantAdmin, "CREATED", "Player", playerId,
          null,
          Map.of("displayName", "Player " + (i + 1), "registeredOrganizationId", merchantId, "status", "ACTIVE"),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));
    }

    for (int i = 0; i < 5 && i < merchantOrgIds.size(); i++) {
      String merchantId = merchantOrgIds.get(i);
      events.add(new AuditEvent(
          platformOperator, "UPDATED", "Organization", merchantId,
          Map.of("status", "ACTIVE"),
          Map.of("status", "INACTIVE"),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));

      events.add(new AuditEvent(
          platformAdmin, "UPDATED", "Organization", merchantId,
          Map.of("status", "INACTIVE"),
          Map.of("status", "ACTIVE"),
          baseTime.plus(eventCount++, ChronoUnit.HOURS)
      ));
    }

    LOG.info("[seed] Audit events: " + events.size() + " total");
  }

  @Override
  public void save(AuditEvent event) {
    // Fire-and-forget: all processing happens async to not block business logic
    executor.submit(() -> {
      if (event == null) {
        LOG.warning("Audit event is null, skipping");
        return;
      }
      try {
        // Convert domain objects to Map for storage (serialization in async thread)
        AuditEvent serializedEvent = new AuditEvent(
            event.actor(),
            event.action(),
            event.targetType(),
            event.targetId(),
            toSerializable(event.before()),
            toSerializable(event.after()),
            event.timestamp()
        );
        events.add(serializedEvent);

        String json = prettyGson.toJson(serializedEvent);
        LOG.info(() -> String.format(
            "[AUDIT] %s | %s %s (id=%s) | by %s | %s",
            event.timestamp(), event.action(), event.targetType(),
            event.targetId(), event.actor().username(), json
        ));
      } catch (Exception e) {
        LOG.log(Level.WARNING, "Failed to save audit event: " + e.getMessage(), e);
      }
    });
  }

  private Object toSerializable(Object obj) {
    if (obj == null) {
      return null;
    }
    if (obj instanceof Map || obj instanceof String || obj instanceof Number || obj instanceof Boolean) {
      return obj;
    }
    if (obj instanceof List<?> list) {
      return list.stream().map(this::toSerializable).toList();
    }
    // Serialize domain object to JSON, then parse back to Map
    String json = gson.toJson(obj);
    return gson.fromJson(json, MAP_TYPE);
  }

  @Override
  public PageResult<AuditEvent> findAll(
      PageRequest pageRequest,
      AuditTrailFilter filter,
      AuditTrailSortField sortBy,
      SortDirection sortDir,
      Set<String> allowedOrganizationIds
  ) {
    Stream<AuditEvent> stream = events.stream();

    if (allowedOrganizationIds != null) {
      stream = stream.filter(e -> {
        String actorOrgId = e.actor().organizationId();
        return actorOrgId != null && allowedOrganizationIds.contains(actorOrgId);
      });
    }

    if (filter != null) {
      if (filter.hasAction()) {
        stream = stream.filter(e -> e.action().equalsIgnoreCase(filter.action()));
      }
      if (filter.hasTargetType()) {
        stream = stream.filter(e -> e.targetType().equalsIgnoreCase(filter.targetType()));
      }
      if (filter.hasTargetId()) {
        stream = stream.filter(e -> e.targetId().equals(filter.targetId()));
      }
      if (filter.hasActorUsername()) {
        String search = filter.actorUsername().toLowerCase();
        stream = stream.filter(e -> e.actor().username().toLowerCase().contains(search));
      }
      if (filter.hasFromDate()) {
        stream = stream.filter(e -> !e.timestamp().isBefore(filter.fromDate()));
      }
      if (filter.hasToDate()) {
        stream = stream.filter(e -> !e.timestamp().isAfter(filter.toDate()));
      }
    }

    List<AuditEvent> filtered = stream.toList();

    Comparator<AuditEvent> comparator = getComparator(sortBy);
    if (sortDir == SortDirection.DESC) {
      comparator = comparator.reversed();
    }

    List<AuditEvent> sorted = filtered.stream()
        .sorted(comparator)
        .toList();

    long totalItems = sorted.size();
    int offset = pageRequest.offset();
    int limit = pageRequest.size();

    List<AuditEvent> paged = sorted.stream()
        .skip(offset)
        .limit(limit)
        .toList();

    return PageResult.of(paged, pageRequest, totalItems);
  }

  private Comparator<AuditEvent> getComparator(AuditTrailSortField sortBy) {
    return switch (sortBy) {
      case TIMESTAMP -> Comparator.comparing(AuditEvent::timestamp);
      case ACTION -> Comparator.comparing(AuditEvent::action);
      case TARGET_TYPE -> Comparator.comparing(AuditEvent::targetType);
    };
  }

  public List<AuditEvent> findAllEvents() {
    return List.copyOf(events);
  }

  public int size() {
    return events.size();
  }

  private static class InstantTypeAdapter extends TypeAdapter<Instant> {
    @Override
    public void write(JsonWriter out, Instant value) throws IOException {
      if (value == null) {
        out.nullValue();
      } else {
        out.value(value.toString());
      }
    }

    @Override
    public Instant read(JsonReader in) throws IOException {
      String value = in.nextString();
      return value == null ? null : Instant.parse(value);
    }
  }

  private static class UuidTypeAdapter extends TypeAdapter<UUID> {
    @Override
    public void write(JsonWriter out, UUID value) throws IOException {
      if (value == null) {
        out.nullValue();
      } else {
        out.value(value.toString());
      }
    }

    @Override
    public UUID read(JsonReader in) throws IOException {
      String value = in.nextString();
      return value == null ? null : UUID.fromString(value);
    }
  }
}
