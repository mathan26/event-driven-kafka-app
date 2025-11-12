package com.eventdriven.repository;

import com.eventdriven.model.EventLog;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public interface EventLogRepository extends JpaRepository<EventLog, String> {
    
    Optional<EventLog> findByEventId(String eventId);
    
    List<EventLog> findByCorrelationId(String correlationId);
    
    List<EventLog> findByStatus(EventLog.EventStatus status);
    
    @Query("SELECT e FROM EventLog e WHERE e.status = :status AND e.retryCount < :maxRetries")
    List<EventLog> findFailedEventsForRetry(
        @Param("status") EventLog.EventStatus status,
        @Param("maxRetries") Integer maxRetries
    );
    
    @Query("SELECT e FROM EventLog e WHERE e.createdAt BETWEEN :startDate AND :endDate")
    List<EventLog> findEventsByDateRange(
        @Param("startDate") Instant startDate,
        @Param("endDate") Instant endDate
    );
    
    @Query("SELECT COUNT(e) FROM EventLog e WHERE e.status = :status AND e.createdAt > :since")
    Long countByStatusSince(
        @Param("status") EventLog.EventStatus status,
        @Param("since") Instant since
    );
}
