package cl.legga.auditoria;

import com.microsoft.azure.functions.ExecutionContext;

import org.junit.jupiter.api.Test;

import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

public class FunctionTest {

    @Test
    public void testEventGridConsumerLegajos() {

        // Arrange: preparar el evento simulado
        String event = """
                {
                    "id": "evt-001",
                    "eventType": "LEGGA.Legajo.Created",
                    "subject": "legajos/123",
                    "data": {
                        "legajoId": 123
                    }
                }
                """;

        ExecutionContext context = mock(ExecutionContext.class);
        Logger logger = mock(Logger.class);

        when(context.getLogger()).thenReturn(logger);

        Function function = new Function();

        // Act: ejecutar el consumidor
        assertDoesNotThrow(() -> function.run(event, context));

        // Assert: verificar que se registraron los mensajes
        verify(logger).info(
                "Evento recibido desde Azure Event Grid para auditoría de legajos.");

        verify(logger).info("Contenido del evento: " + event);
    }
}