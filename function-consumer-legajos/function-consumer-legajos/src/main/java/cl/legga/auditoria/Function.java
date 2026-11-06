package cl.legga.auditoria;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.EventGridTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.Instant;
import java.util.UUID;
import java.util.logging.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class Function {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("EventGridConsumerLegajos")
    public void run(
            @EventGridTrigger(name = "event") String event,
            final ExecutionContext context) {

        Logger logger = context.getLogger();

        try {
            JsonNode json = mapper.readTree(event);

            String eventId = json.path("id").asText();
            String eventType = json.path("eventType").asText();
            String subject = json.path("subject").asText();

            JsonNode data = json.path("data");

            String actorId = data.path("actorId").asText(null);
            String entityId = data.path("legajoId").asText(null);

            if (eventId == null || eventId.isBlank()) {
                throw new IllegalArgumentException("El evento no contiene id");
            }

            if (eventType == null || eventType.isBlank()) {
                throw new IllegalArgumentException("El evento no contiene eventType");
            }

            String jdbcUrl = String.format(
                    "jdbc:postgresql://%s:%s/%s?sslmode=require",
                    System.getenv("PGHOST"),
                    System.getenv("PGPORT"),
                    System.getenv("PGDATABASE"));

            try (Connection connection = DriverManager.getConnection(
                    jdbcUrl,
                    System.getenv("PGUSER"),
                    System.getenv("PGPASSWORD"))) {

                String sql = """
                    INSERT INTO auditoria.auditoria (
                        event_id,
                        actor_id,
                        accion,
                        entidad,
                        entidad_id,
                        resultado,
                        fecha_hora,
                        metadata,
                        evento_original
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)
                    ON CONFLICT (event_id) DO NOTHING
                    """;

                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setObject(1, UUID.fromString(eventId));
                    statement.setString(2, actorId);
                    statement.setString(3, eventType);
                    statement.setString(4, subject);
                    statement.setString(5, entityId);
                    statement.setString(6, "RECIBIDO");
                    statement.setTimestamp(7, Timestamp.from(Instant.now()));
                    statement.setString(8, data.toString());
                    statement.setString(9, json.toString());

                    int inserted = statement.executeUpdate();

                    if (inserted == 1) {
                        logger.info("Evento guardado en PostgreSQL: " + eventId);
                    } else {
                        logger.info("Evento duplicado ignorado: " + eventId);
                    }
                }
            }

        } catch (Exception ex) {
            logger.severe("Error al persistir evento de auditoría: " + ex.getMessage());
            throw new RuntimeException("No se pudo persistir el evento", ex);
        }
    }
}