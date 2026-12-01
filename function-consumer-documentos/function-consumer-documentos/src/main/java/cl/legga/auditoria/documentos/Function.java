
package cl.legga.auditoria.documentos;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.EventGridTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.logging.Logger;

public class Function {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final Set<String> EVENTOS_PERMITIDOS = Set.of(
            "Legga.Documentos.Cargado",
            "Legga.Documentos.Descargado",
            "Legga.Documentos.Renombrado",
            "Legga.Documentos.Desvinculado"
    );

    @FunctionName("AuditoriaDocumentos")
    public void run(
            @EventGridTrigger(name = "event") String event,
            final ExecutionContext context) throws Exception {

        Logger logger = context.getLogger();

        logger.info("Evento recibido desde Event Grid para auditoría de documentos.");

        JsonNode root = OBJECT_MAPPER.readTree(event);

        String eventId = root.path("id").asText(null);
        String eventType = root.path("eventType").asText(null);
        String eventTimeText = root.path("eventTime").asText(null);

        JsonNode data = root.path("data");

        if (eventId == null || eventId.isBlank()
                || eventType == null || eventType.isBlank()
                || eventTimeText == null || eventTimeText.isBlank()
                || data.isMissingNode() || data.isNull()) {

            throw new IllegalArgumentException(
                    "El evento no contiene id, eventType, eventTime o data.");
        }

        // Esta Function solo procesa eventos del dominio Documentos.
        if (!EVENTOS_PERMITIDOS.contains(eventType)) {
            logger.warning("Evento fuera del alcance de auditoría ignorado: " + eventType);
            return;
        }

        String actorId = data.path("actorId").asText(null);
        String documentoId = data.path("documentoId").asText(null);
        String institucionId = data.path("institucionId").asText(null);

        // Validación de los campos obligatorios del evento.
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException(
                    "El evento no contiene actorId.");
        }

        if (documentoId == null || documentoId.isBlank()) {
            throw new IllegalArgumentException(
                    "El evento no contiene documentoId.");
        }

        if (institucionId == null || institucionId.isBlank()) {
            throw new IllegalArgumentException(
                    "El evento no contiene institucionId.");
        }

        UUID eventUuid;
        UUID institucionUuid;

        try {
            eventUuid = UUID.fromString(eventId);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(
                    "El id del evento no tiene un formato UUID válido.", ex);
        }

        // Se valida el formato del documentoId, pero se almacena como String,
        // porque la columna entidad_id de PostgreSQL es VARCHAR.
        try {
            UUID.fromString(documentoId);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(
                    "El documentoId no tiene un formato UUID válido.", ex);
        }

        try {
            institucionUuid = UUID.fromString(institucionId);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(
                    "El institucionId no tiene un formato UUID válido.", ex);
        }

        Instant eventTime;

        try {
            eventTime = Instant.parse(eventTimeText);
        } catch (Exception ex) {
            throw new IllegalArgumentException(
                    "El eventTime recibido no tiene un formato ISO-8601 válido.", ex);
        }

        String metadata = OBJECT_MAPPER.writeValueAsString(data);
        String eventoOriginal = OBJECT_MAPPER.writeValueAsString(root);

        String jdbcUrl = String.format(
                "jdbc:postgresql://%s:%s/%s?sslmode=require",
                requiredEnv("PGHOST"),
                requiredEnv("PGPORT"),
                requiredEnv("PGDATABASE"));

        String sql = """
                INSERT INTO auditoria.auditoria (
                    event_id,
                    actor_id,
                    accion,
                    entidad,
                    entidad_id,
                    resultado,
                    fecha_hora,
                    correlation_id,
                    metadata,
                    evento_original,
                    creado_en,
                    institucion_id
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb),
                    CAST(? AS jsonb), ?, ?
                )
                ON CONFLICT (event_id) DO NOTHING
                """;

        Timestamp processedAt = Timestamp.from(Instant.now());
        Timestamp occurredAt = Timestamp.from(eventTime);

        try (Connection connection = DriverManager.getConnection(
                    jdbcUrl,
                    requiredEnv("PGUSER"),
                    requiredEnv("PGPASSWORD"));
             PreparedStatement statement = connection.prepareStatement(sql)) {

            statement.setObject(1, eventUuid);
            statement.setString(2, actorId);
            statement.setString(3, eventType);
            statement.setString(4, "DOCUMENTO");

            // entidad_id es VARCHAR en PostgreSQL.
            statement.setString(5, documentoId);

            statement.setString(6, "RECIBIDO");
            statement.setTimestamp(7, occurredAt);
            statement.setNull(8, Types.VARCHAR);
            statement.setString(9, metadata);
            statement.setString(10, eventoOriginal);
            statement.setTimestamp(11, processedAt);
            statement.setObject(12, institucionUuid);

            int rowsInserted = statement.executeUpdate();

            if (rowsInserted == 1) {
                logger.info("Evento registrado en auditoría. eventId=" + eventId);
            } else {
                logger.info("Evento duplicado ignorado. eventId=" + eventId);
            }

        } catch (SQLException ex) {
            logger.severe(
                    "Error SQL al registrar evento de auditoría: " + ex.getMessage());
            throw ex;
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
