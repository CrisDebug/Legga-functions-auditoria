package cl.legga.auditoria;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.EventGridTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * Consumidor de eventos de auditoría del microservicio Legajos.
 *
 * Recibe eventos publicados en Azure Event Grid y los persiste
 * en la tabla central auditoria.auditoria de PostgreSQL.
 */
public class Function {

    // ObjectMapper permite interpretar el JSON recibido desde Event Grid.
    private static final ObjectMapper mapper = new ObjectMapper();

    /**
     * Nombre de la Azure Function.
     *
     * Debe ser distinto al nombre de la función que consume eventos
     * del microservicio Documentos.
     */
    @FunctionName("EventGridConsumerLegajos")
    public void run(
            @EventGridTrigger(name = "event") String event,
            final ExecutionContext context) {

        Logger logger = context.getLogger();

        try {
            // Convertimos el evento recibido a un objeto JSON.
            JsonNode json = mapper.readTree(event);

            // Datos generales del evento Event Grid.
            String eventId = json.path("id").asText(null);
            String eventType = json.path("eventType").asText(null);
            String subject = json.path("subject").asText(null);

            // Fecha en que ocurrió el evento según el publicador.
            String eventTime = json.path("eventTime").asText(null);

            // Datos específicos del evento de Legajos.
            JsonNode data = json.path("data");

            String actorId = data.path("actorId").asText(null);
            String entityId = data.path("legajoId").asText(null);

            // Validamos los campos mínimos necesarios para registrar el evento.
            if (eventId == null || eventId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene id");
            }

            if (eventType == null || eventType.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene eventType");
            }

            if (eventTime == null || eventTime.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene eventTime");
            }

            if (entityId == null || entityId.isBlank()) {
                throw new IllegalArgumentException(
                        "El evento no contiene legajoId");
            }

            // Convertimos el ID del evento a UUID.
            // Si el formato es inválido, se genera un error y no se persiste.
            UUID eventUuid = UUID.fromString(eventId);

            // La fecha del evento se obtiene desde Event Grid.
            // OffsetDateTime interpreta correctamente la zona horaria del timestamp.
            Instant occurredAt = OffsetDateTime.parse(eventTime).toInstant();

            // Fecha y hora en que el consumidor procesa el evento.
            Instant processedAt = Instant.now();

            // Construimos la URL de conexión usando variables de entorno.
            // No se almacenan credenciales directamente en el código.
            String jdbcUrl = String.format(
                    "jdbc:postgresql://%s:%s/%s?sslmode=require",
                    System.getenv("PGHOST"),
                    System.getenv("PGPORT"),
                    System.getenv("PGDATABASE"));

            // Abrimos la conexión con PostgreSQL.
            try (Connection connection = DriverManager.getConnection(
                    jdbcUrl,
                    System.getenv("PGUSER"),
                    System.getenv("PGPASSWORD"))) {

                /*
                 * Insertamos el evento en la tabla central de auditoría.
                 *
                 * ON CONFLICT (event_id) DO NOTHING:
                 * evita insertar dos veces el mismo evento si Event Grid
                 * lo entrega nuevamente.
                 *
                 * correlation_id se registra como NULL porque el evento
                 * actual no entrega ese dato.
                 */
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
                        creado_en
                    )
                    VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb, ?
                    )
                    ON CONFLICT (event_id) DO NOTHING
                    """;

                try (PreparedStatement statement =
                             connection.prepareStatement(sql)) {

                    // ID único del evento Event Grid.
                    statement.setObject(1, eventUuid);

                    // Identidad que realizó la acción, si viene informada.
                    statement.setString(2, actorId);

                    // Tipo de acción: por ejemplo, Legga.Legajos.Creado.
                    statement.setString(3, eventType);

                    // Entidad o contexto informado por el publicador.
                    statement.setString(4, subject);

                    // Identificador del legajo afectado.
                    statement.setString(5, entityId);

                    // Resultado del procesamiento del evento.
                    statement.setString(6, "RECIBIDO");

                    // Momento en que ocurrió la acción.
                    statement.setTimestamp(
                            7,
                            Timestamp.from(occurredAt));

                    // Correlation ID no disponible en el evento actual.
                    statement.setString(8, null);

                    // Datos específicos del evento como JSON.
                    statement.setString(9, data.toString());

                    // Evento original completo como JSON.
                    statement.setString(10, json.toString());

                    // Momento en que se registra el evento en auditoría.
                    statement.setTimestamp(
                            11,
                            Timestamp.from(processedAt));

                    // Ejecutamos la inserción.
                    int inserted = statement.executeUpdate();

                    // Si inserted es 1, el evento se insertó.
                    // Si es 0, ya existía y fue ignorado por idempotencia.
                    if (inserted == 1) {
                        logger.info(
                                "Evento de Legajos guardado en PostgreSQL: "
                                        + eventId);
                    } else {
                        logger.info(
                                "Evento duplicado de Legajos ignorado: "
                                        + eventId);
                    }
                }
            }

        } catch (Exception ex) {
            // Registramos el error técnico en los logs de Azure Functions.
            logger.severe(
                    "Error al persistir evento de auditoría de Legajos: "
                            + ex.getMessage());

            // Propagamos el error para que el runtime pueda gestionar
            // el fallo y el mecanismo de reintentos configurado.
            throw new RuntimeException(
                    "No se pudo persistir el evento de Legajos",
                    ex);
        }
    }
}