
package cl.legga.auditoria;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.EventGridTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.logging.Logger;

public class Function {

    private static final ObjectMapper mapper = new ObjectMapper();

    private static final Set<String> EVENTOS_PERMITIDOS = Set.of(
            "Legga.Legajos.Creado",
            "Legga.Legajos.Actualizado",
            "Legga.Legajos.Archivado",
            "Legga.Legajos.Reactivado"
    );

    @FunctionName("EventGridConsumerLegajos")
    public void run(
            @EventGridTrigger(name = "event") String event,
            final ExecutionContext context) {

        Logger logger = context.getLogger();

        try {
            JsonNode json = mapper.readTree(event);

            String eventId = json.path("id").asText(null);
            String eventType = json.path("eventType").asText(null);

            if (eventId == null || eventId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene id.");
            }

            if (eventType == null || eventType.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene eventType.");
            }

            // Esta Function solo procesa eventos del dominio Legajos.
            if (!EVENTOS_PERMITIDOS.contains(eventType)) {
                logger.info(
                        "Evento fuera del dominio de Legajos ignorado: " + eventType);
                return;
            }

            JsonNode data = json.path("data");

            if (data.isMissingNode() || data.isNull()) {
                throw new IllegalArgumentException(
                        "El evento no contiene data.");
            }

            String actorId = data.path("actorId").asText(null);
            String legajoId = data.path("legajoId").asText(null);
            String institucionId = data.path("institucionId").asText(null);

            // Validación de los identificadores obligatorios.
            if (legajoId == null || legajoId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene legajoId.");
            }

            if (institucionId == null || institucionId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene institucionId.");
            }

            if (actorId == null || actorId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene actorId.");
            }

            UUID uuidEventId;
            UUID uuidInstitucionId;

            // Validación del identificador del evento.
            try {
                uuidEventId = UUID.fromString(eventId);
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException(
                        "El id del evento no tiene un formato UUID válido.", ex);
            }

            // Se valida el formato UUID de legajoId,
            // pero se almacena como String porque entidad_id es VARCHAR.
            try {
                UUID.fromString(legajoId);
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException(
                        "El legajoId no tiene un formato UUID válido.", ex);
            }

            // Validación del identificador de institución.
            try {
                uuidInstitucionId = UUID.fromString(institucionId);
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException(
                        "El institucionId no tiene un formato UUID válido.", ex);
            }

            String jdbcUrl = String.format(
                    "jdbc:postgresql://%s:%s/%s?sslmode=require",
                    requiredEnv("PGHOST"),
                    requiredEnv("PGPORT"),
                    requiredEnv("PGDATABASE"));

            try (Connection connection = DriverManager.getConnection(
                    jdbcUrl,
                    requiredEnv("PGUSER"),
                    requiredEnv("PGPASSWORD"))) {

                String sql = """
                        INSERT INTO auditoria.auditoria (
                            event_id,
                            actor_id,
                            accion,
                            entidad,
                            entidad_id,
                            institucion_id,
                            resultado,
                            fecha_hora,
                            metadata,
                            evento_original
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb)
                        ON CONFLICT (event_id) DO NOTHING
                        """;

                try (PreparedStatement statement =
                        connection.prepareStatement(sql)) {

                    statement.setObject(1, uuidEventId);
                    statement.setString(2, actorId);
                    statement.setString(3, eventType);
                    statement.setString(4, "LEGAJO");

                    // entidad_id es VARCHAR en PostgreSQL.
                    statement.setString(5, legajoId);

                    statement.setObject(6, uuidInstitucionId);
                    statement.setString(7, "RECIBIDO");
                    statement.setTimestamp(8, Timestamp.from(Instant.now()));
                    statement.setString(9, data.toString());
                    statement.setString(10, json.toString());

                    int inserted = statement.executeUpdate();

                    if (inserted == 1) {
                        logger.info(
                                "Evento de Legajos guardado en PostgreSQL: " + eventId);
                    } else {
                        logger.info(
                                "Evento duplicado ignorado: " + eventId);
                    }
                }
            }

        } catch (Exception ex) {
            logger.severe(
                    "Error al persistir evento de auditoría: " + ex.getMessage());

            throw new RuntimeException(
                    "No se pudo persistir el evento", ex);
        }
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Falta la variable de entorno requerida: " + name);
        }

        return value;
    }
}
