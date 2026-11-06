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

/**
 * Azure Function que consume eventos de MS-Documentos desde Event Grid
 * y los registra en la tabla central auditoria.auditoria de PostgreSQL.
 *
 * Alcance MVP:
 * - Legga.Documentos.Cargado
 * - Legga.Documentos.Desvinculado
 *
 * La Function no consulta ni descarga archivos desde Blob Storage.
 */
public class Function {

    // Permite convertir el evento JSON recibido desde Event Grid a JsonNode.
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    // Eventos de documentos que forman parte de la trazabilidad del MVP.
    private static final Set<String> EVENTOS_PERMITIDOS = Set.of(
            "Legga.Documentos.Cargado",
            "Legga.Documentos.Desvinculado");

    /**
     * Punto de entrada de Azure Functions.
     *
     * @param event   Evento JSON recibido desde Event Grid.
     * @param context Contexto de ejecución de Azure Functions.
     */
    @FunctionName("AuditoriaDocumentos")
    public void run(
            @EventGridTrigger(name = "event") String event,
            final ExecutionContext context) throws Exception {

        Logger logger = context.getLogger();

        // Evitamos registrar el contenido completo del evento en los logs.
        logger.info("Evento recibido desde Event Grid para auditoría de documentos.");

        // Convertimos el evento recibido a un árbol JSON.
        JsonNode root = OBJECT_MAPPER.readTree(event);

        // Datos del sobre estándar de Event Grid.
        String eventId = root.path("id").asText(null);
        String eventType = root.path("eventType").asText(null);
        String subject = root.path("subject").asText(null);
        String eventTimeText = root.path("eventTime").asText(null);

        // Datos propios del evento publicado por MS-Documentos.
        JsonNode data = root.path("data");

        // Validamos los campos básicos del sobre Event Grid.
        if (eventId == null
                || eventType == null
                || eventTimeText == null
                || data.isMissingNode()
                || data.isNull()) {

            throw new IllegalArgumentException(
                    "El evento no contiene id, eventType, eventTime o data.");
        }

        // Solo procesamos los eventos incluidos en el alcance del MVP.
        if (!EVENTOS_PERMITIDOS.contains(eventType)) {
            logger.warning("Evento fuera del alcance de auditoría ignorado: " + eventType);
            return;
        }

        // Event Grid entrega el ID como texto.
        // La tabla central utiliza UUID, por eso validamos y convertimos el valor.
        UUID eventUuid;

        try {
            eventUuid = UUID.fromString(eventId);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(
                    "El id del evento no tiene un formato UUID válido.",
                    ex);
        }

        // Fecha y hora en que ocurrió el evento según Event Grid.
        // Esto es distinto del momento en que la Function lo procesa.
        Instant eventTime;

        try {
            eventTime = Instant.parse(eventTimeText);
        } catch (Exception ex) {
            throw new IllegalArgumentException(
                    "El eventTime recibido no tiene un formato ISO-8601 válido.",
                    ex);
        }

        // Identificador del usuario que realizó la acción.
        // Puede ser null si el productor todavía no lo incluye.
        String actorId = data.path("actorId").asText(null);

        // Identificador del documento afectado.
        String documentoId = data.path("documentoId").asText(null);

        // Guardamos el objeto data completo como metadata.
        // Así se conserva legajoId y cualquier otro dato del evento.
        String metadata = OBJECT_MAPPER.writeValueAsString(data);

        // Conservamos el evento completo para facilitar la reconstrucción
        // de la operación realizada.
        String eventoOriginal = OBJECT_MAPPER.writeValueAsString(root);

        // Configuración de conexión a PostgreSQL mediante variables de entorno.
        // No se guardan credenciales directamente en el código.
        String jdbcUrl = String.format(
                "jdbc:postgresql://%s:%s/%s?sslmode=require",
                requiredEnv("PGHOST"),
                requiredEnv("PGPORT"),
                requiredEnv("PGDATABASE"));

        /*
         * INSERT sobre la estructura que confirmamos en auditoria_db:
         *
         * id -> generado por la base de datos
         * event_id -> UUID único del evento
         * actor_id -> actor que ejecutó la acción
         * accion -> eventType
         * entidad -> subject de Event Grid
         * entidad_id -> documentoId
         * resultado -> RECIBIDO
         * fecha_hora -> eventTime del evento
         * correlation_id -> NULL por ahora
         * metadata -> data completo en JSONB
         * evento_original -> evento completo en JSONB
         * creado_en -> instante de procesamiento
         *
         * ON CONFLICT evita insertar dos veces el mismo event_id.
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
                    ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb),
                    CAST(? AS jsonb), ?
                )
                ON CONFLICT (event_id) DO NOTHING
                """;

        // Momento en que esta Function procesa el evento.
        Timestamp processedAt = Timestamp.from(Instant.now());

        // Momento en que ocurrió el evento, informado por Event Grid.
        Timestamp occurredAt = Timestamp.from(eventTime);

        // Abrimos conexión y sentencia con cierre automático de recursos.
        try (Connection connection = DriverManager.getConnection(
                jdbcUrl,
                requiredEnv("PGUSER"),
                requiredEnv("PGPASSWORD"));
                PreparedStatement statement = connection.prepareStatement(sql)) {

            // 1. event_id
            statement.setObject(1, eventUuid);

            // 2. actor_id
            statement.setString(2, actorId);

            // 3. accion
            statement.setString(3, eventType);

            // 4. entidad
            statement.setString(4, subject);

            // 5. entidad_id
            statement.setString(5, documentoId);

            // 6. resultado
            statement.setString(6, "RECIBIDO");

            // 7. fecha_hora: momento real del evento.
            statement.setTimestamp(7, occurredAt);

            // 8. correlation_id: aún no se utiliza en el MVP.
            statement.setNull(8, Types.VARCHAR);

            // 9. metadata: data completo como JSONB.
            statement.setString(9, metadata);

            // 10. evento_original: evento completo como JSONB.
            statement.setString(10, eventoOriginal);

            // 11. creado_en: momento de procesamiento.
            statement.setTimestamp(11, processedAt);

            // Ejecutamos el INSERT.
            int rowsInserted = statement.executeUpdate();

            // Si insertó una fila, el evento quedó registrado.
            // Si insertó cero filas, event_id ya existía y se ignoró el duplicado.
            if (rowsInserted == 1) {
                logger.info(
                        "Evento registrado en auditoría. eventId=" + eventId);
            } else {
                logger.info(
                        "Evento duplicado ignorado. eventId=" + eventId);
            }

        } catch (SQLException ex) {
            // Registramos el error técnico y lo relanzamos para que
            // Azure Functions pueda aplicar su manejo de errores/reintentos.
            logger.severe(
                    "Error SQL al registrar evento de auditoría: "
                            + ex.getMessage());

            throw ex;
        }
    }

    /**
     * Obtiene una variable de entorno obligatoria.
     *
     * Si no existe o está vacía, detiene la ejecución con un mensaje claro.
     *
     * @param name Nombre de la variable de entorno.
     * @return Valor configurado.
     */
    private static String requiredEnv(String name) {

        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Falta la variable de entorno requerida: " + name);
        }

        return value;
    }
}