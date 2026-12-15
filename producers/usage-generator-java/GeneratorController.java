package dev.streamingplayground.usage;

import dev.streamingplayground.usage.GenerationService.Status;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/generator")
public final class GeneratorController {
    private final GenerationService service;

    public GeneratorController(GenerationService service) {
        this.service = service;
    }

    @GetMapping
    Status status() {
        return service.status();
    }

    @GetMapping("/latest")
    Map<String, Object> latest() {
        var event = service.latest();
        if (event == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No acknowledged events");
        }
        return Evidence.fields(event);
    }

    @PostMapping(path = "/runs", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    Status start(@RequestBody GenerationRequest request) {
        try {
            return service.start(request);
        } catch (IllegalStateException busy) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, busy.getMessage(), busy);
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalid.getMessage(), invalid);
        }
    }

    @PostMapping(path = "/stop", consumes = MediaType.APPLICATION_JSON_VALUE)
    Status stop() {
        return service.stop();
    }
}
