/**
 * PROJECT C — Real-Time Log Aggregator
 * ═══════════════════════════════════════════════════════════════════════════
 * Centralized logging system: multiple services emit logs → RabbitMQ routes
 * them to different sinks (console, file, alerting) based on severity.
 *
 * ARCHITECTURE:
 *  services/
 *    auth-service.js  ─┐
 *    api-service.js   ─┤──► logs.topic exchange ──► console-sink.js (all logs)
 *    payment.js       ─┘                        ──► alert-sink.js   (errors only)
 *                                               ──► metrics-sink.js (all — count)
 *
 * PATTERNS:
 *  ✓ Topic exchange for log level + service routing
 *  ✓ Multiple sinks subscribe to same exchange (each gets own copy)
 *  ✓ Structured log format (JSON)
 *  ✓ Metrics aggregation (count by level/service)
 *
 * HOW TO RUN:
 *   Terminal 1: node sinks/console-sink.js        (pretty-print all logs)
 *   Terminal 2: node sinks/alert-sink.js          (error alerts only)
 *   Terminal 3: node sinks/metrics-sink.js        (aggregate counts)
 *   Terminal 4: node services/log-emitter.js      (simulate multiple services)
 */

// This file is the entry point documentation — actual code in subdirectories
console.log("See subdirectories: services/ and sinks/");
console.log("Run order:");
console.log("  node sinks/console-sink.js");
console.log("  node sinks/alert-sink.js");
console.log("  node sinks/metrics-sink.js");
console.log("  node services/log-emitter.js");
