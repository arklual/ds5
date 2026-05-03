package ru.arklual.sharding.router;

public record MigrationResult(int totalKeys, int movedKeys, long timeMs) {
}
