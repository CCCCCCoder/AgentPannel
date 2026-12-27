package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import local.agentpannel.EvidenceSupport;

/**
 * External test control process running inside the JUnit parent JVM (outside every tested child JVM).
 * Launches independent JDK 21 child JVMs, waits for fsync'd checkpoint marker files, issues OS-level
 * force kill (Process.destroyForcibly + taskkill /F /T fallback), and preserves both
 * crashed-before-recovery/ and recovered-after-restart/ full-directory snapshots.
 */
public final class ExternalCrashController {
    public static final String SHUTDOWN_HOOK_SENTINEL = "graceful-shutdown-hook-ran.txt";
    public static final String CRASHED_DIR_NAME = "crashed-before-recovery";
    public static final String RECOVERED_DIR_NAME = "recovered-after-restart";

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    public record CaseHandle(
            String caseName,
            Path caseDir,
            Path sourceWorkspace,
            Path crashedDir,
            Path recoveredDir,
            Path markerDir,
            Path sidecarPath) {}

    public record ChildHandle(
            Process process,
            long pid,
            Path workspace,
            Path markerFile,
            Path stdoutLog) {}

    public record CrashResult(
            long childPid,
            long markerPid,
            String checkpoint,
            int exitCode,
            boolean exitedAfterDestroyForcibly,
            boolean taskkillFallbackUsed,
            boolean gracefulShutdownHookAbsent,
            boolean processTreeExited,
            String markerFilePath,
            String manifestPath,
            int snapshotFileCount,
            long snapshotBytes) {}

    private final Path runRoot;
    private final String javaExecutable;

    public ExternalCrashController() {
        this(EvidenceSupport.evidenceRoot());
    }

    public ExternalCrashController(Path runRoot) {
        this.runRoot = runRoot.toAbsolutePath().normalize();
        this.javaExecutable = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
    }

    public Path runRoot() {
        return runRoot;
    }

    public CaseHandle newCase(String caseName) {
        Path caseDir = runRoot.resolve("fault-snapshots").resolve(caseName).normalize();
        if (!caseDir.startsWith(runRoot)) {
            throw new IllegalArgumentException("caseDir escaped runRoot");
        }
        deleteTreeQuietly(caseDir);
        Path sourceWorkspace = caseDir.resolve("child-source-workspace");
        Path crashedDir = caseDir.resolve(CRASHED_DIR_NAME);
        Path recoveredDir = caseDir.resolve(RECOVERED_DIR_NAME);
        Path markerDir = caseDir.resolve("checkpoint-markers");
        try {
            Files.createDirectories(sourceWorkspace);
            Files.createDirectories(markerDir);
        } catch (IOException e) {
            throw new IllegalStateException("unable to create case directories for " + caseName, e);
        }
        Path sidecar = runRoot.resolve("sidecar-audit").resolve(caseName + ".jsonl");
        try {
            Files.createDirectories(sidecar.getParent());
            Files.deleteIfExists(sidecar);
        } catch (IOException e) {
            throw new IllegalStateException("unable to create sidecar dir", e);
        }
        return new CaseHandle(caseName, caseDir, sourceWorkspace, crashedDir, recoveredDir, markerDir, sidecar);
    }

    public ChildHandle startChild(
            CaseHandle c, Path childWorkspace, String mode, List<String> extraArgs, Map<String, String> extraEnv)
            throws IOException {
        return startChildWithMain(
                c, childWorkspace, mode, extraArgs, extraEnv, ExternalCrashChildMain.class.getName());
    }

    public ChildHandle startChildWithMain(
            CaseHandle c, Path childWorkspace, String mode, List<String> extraArgs, Map<String, String> extraEnv,
            String mainClass)
            throws IOException {
        Path markerFile = c.markerDir().resolve(mode + "-" + System.nanoTime() + "-checkpoint.json");
        Files.deleteIfExists(markerFile);
        String tag = mode.replaceAll("[^A-Za-z0-9._-]", "_") + "-" + System.nanoTime();
        Path stdoutLog = c.caseDir().resolve(tag + "-stdout.log");
        List<String> cmd = new ArrayList<>();
        cmd.add(javaExecutable);
        cmd.add("-Dfile.encoding=UTF-8");
        cmd.add("-Duser.timezone=UTC");
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(mainClass);
        cmd.add(childWorkspace.toString());
        cmd.add(mode);
        cmd.addAll(extraArgs);
        cmd.add(markerFile.toString());
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);
        pb.redirectOutput(stdoutLog.toFile());
        if (extraEnv != null) {
            pb.environment().putAll(extraEnv);
        }
        pb.environment().remove("APP_MODEL_API_KEY");
        Files.deleteIfExists(childWorkspace.resolve(SHUTDOWN_HOOK_SENTINEL));
        Process p = pb.start();
        return new ChildHandle(p, p.pid(), childWorkspace, markerFile, stdoutLog);
    }

    public Map<String, Object> awaitMarker(ChildHandle child, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.isRegularFile(child.markerFile())) {
                try {
                    byte[] bytes = Files.readAllBytes(child.markerFile());
                    if (bytes.length > 0) {
                        Map<String, Object> map = MAPPER.readValue(bytes, Map.class);
                        Object pid = map.get("pid");
                        Object checkpoint = map.get("checkpoint");
                        if (pid != null && checkpoint != null) {
                            long markerPid = ((Number) pid).longValue();
                            if (markerPid != child.pid()) {
                                throw new AssertionError("marker pid " + markerPid + " != child pid " + child.pid());
                            }
                            if (map.get("occurredAt") == null || map.get("taskId") == null || map.get("turnId") == null) {
                                throw new AssertionError("marker missing required fields: " + map);
                            }
                            return map;
                        }
                    }
                } catch (com.fasterxml.jackson.core.JsonProcessingException partial) {
                } catch (IOException e) {
                }
            }
            if (!child.process().isAlive()) {
                throw new AssertionError("child exited before writing checkpoint marker, exit="
                        + safeExitValue(child.process()) + ", log=" + readLogTail(child.stdoutLog()));
            }
            sleep(30);
        }
        throw new AssertionError("timed out waiting for checkpoint marker " + child.markerFile()
                + " processAlive=" + child.process().isAlive() + " logTail=" + readLogTail(child.stdoutLog()));
    }

    public CrashResult forceKillAtMarker(CaseHandle c, ChildHandle child, Map<String, Object> marker)
            throws Exception {
        if (!Files.isRegularFile(child.markerFile())) {
            throw new AssertionError("checkpoint marker vanished before external kill");
        }
        child.process().destroyForcibly();
        boolean exitedDirectly = child.process().waitFor(5, TimeUnit.SECONDS);
        boolean usedTaskkill = false;
        if (!exitedDirectly) {
            usedTaskkill = runTaskkill(child.pid());
            child.process().waitFor(15, TimeUnit.SECONDS);
        }
        boolean exited = child.process().waitFor(30, TimeUnit.SECONDS);
        if (!exited) {
            throw new AssertionError("child process still alive after destroyForcibly + taskkill: pid=" + child.pid());
        }
        int exitValue = child.process().exitValue();
        if (exitValue == 0) {
            throw new AssertionError("OS force kill must produce non-zero exit code, got 0");
        }
        runTaskkill(child.pid());
        sleep(150);
        boolean treeExited = !isPidAlive(child.pid());
        if (!treeExited) {
            throw new AssertionError("process pid still alive after force kill: " + child.pid());
        }
        Path hookSentinel = child.workspace().resolve(SHUTDOWN_HOOK_SENTINEL);
        boolean hookAbsent = true;
        if (Files.exists(hookSentinel)) {
            String content = Files.readString(hookSentinel, StandardCharsets.UTF_8);
            hookAbsent = !content.contains("pid=" + child.pid());
        }
        if (!hookAbsent) {
            throw new AssertionError("graceful shutdown hook executed — not an OS force kill: " + hookSentinel);
        }

        Path crashedDir = c.crashedDir();
        deleteTreeQuietly(crashedDir);
        copyTree(child.workspace(), crashedDir);
        Map<String, String> manifest = sha256Tree(crashedDir);
        Path manifestFile = c.caseDir().resolve("manifest-sha256.json");
        Map<String, Object> manifestDoc = new LinkedHashMap<>();
        manifestDoc.put("case", c.caseName());
        manifestDoc.put("snapshotRole", CRASHED_DIR_NAME);
        manifestDoc.put("snapshotPath", crashedDir.toString());
        manifestDoc.put("sourceChildWorkspace", child.workspace().toString());
        manifestDoc.put("sourceChildPid", child.pid());
        manifestDoc.put("exitCode", exitValue);
        manifestDoc.put("externalControllerPid", ProcessHandle.current().pid());
        manifestDoc.put("capturedAt", Instant.now().toString());
        manifestDoc.put("checkpointMarker", marker);
        manifestDoc.put("fileCount", manifest.size());
        long totalBytes = 0L;
        for (String rel : manifest.keySet()) {
            totalBytes += Files.size(crashedDir.resolve(rel));
        }
        manifestDoc.put("totalBytes", totalBytes);
        manifestDoc.put("sha256ByRelativePath", manifest);
        writeJsonForced(manifestFile, manifestDoc);

        Map<String, String> afterWrite = sha256Tree(crashedDir);
        if (!manifest.equals(afterWrite)) {
            throw new AssertionError("snapshot manifest mismatch immediately after snapshot creation");
        }
        return new CrashResult(
                child.pid(), ((Number) marker.get("pid")).longValue(), String.valueOf(marker.get("checkpoint")),
                exitValue, exitedDirectly, usedTaskkill, hookAbsent, treeExited,
                child.markerFile().toString(), manifestFile.toString(), manifest.size(), totalBytes);
    }

    public void prepareRecoveredFromCrashed(CaseHandle c) throws IOException {
        deleteTreeQuietly(c.recoveredDir());
        copyTree(c.crashedDir(), c.recoveredDir());
        Map<String, String> a = sha256Tree(c.crashedDir());
        Map<String, String> b = sha256Tree(c.recoveredDir());
        if (!a.equals(b)) {
            throw new AssertionError("recovered initial copy does not match crashed snapshot");
        }
    }

    @SuppressWarnings("unchecked")
    public void assertCrashedSceneImmutable(CaseHandle c) throws IOException {
        Path manifestFile = c.caseDir().resolve("manifest-sha256.json");
        Map<String, Object> doc = MAPPER.readValue(manifestFile.toFile(), Map.class);
        Map<String, String> expected = (Map<String, String>) doc.get("sha256ByRelativePath");
        Map<String, String> current = sha256Tree(c.crashedDir());
        if (!expected.equals(current)) {
            throw new AssertionError("crashed-before-recovery/ was modified after capture!");
        }
    }

    public int runChildToCompletion(
            CaseHandle c, Path workspace, String mode, List<String> extraArgs, Map<String, String> extraEnv,
            Duration timeout, int expectedExitCode) throws Exception {
        return runChildToCompletionWithMain(
                c, workspace, mode, extraArgs, extraEnv, timeout, expectedExitCode,
                ExternalCrashChildMain.class.getName());
    }

    public int runChildToCompletionWithMain(
            CaseHandle c, Path workspace, String mode, List<String> extraArgs, Map<String, String> extraEnv,
            Duration timeout, int expectedExitCode, String mainClass) throws Exception {
        ChildHandle child = startChildWithMain(c, workspace, mode, extraArgs, extraEnv, mainClass);
        boolean done = child.process().waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!done) {
            child.process().destroyForcibly();
            runTaskkill(child.pid());
            child.process().waitFor(10, TimeUnit.SECONDS);
            runTaskkill(child.pid());
            throw new AssertionError("child did not finish within " + timeout + ": mode=" + mode
                    + " log=" + readLogTail(child.stdoutLog()));
        }
        int code = child.process().exitValue();
        if (code != expectedExitCode) {
            throw new AssertionError("child exited with " + code + " expected " + expectedExitCode
                    + " mode=" + mode + " log=" + readLogTail(child.stdoutLog()));
        }
        return code;
    }

    public static Map<String, String> sha256Tree(Path root) throws IOException {
        Map<String, String> map = new TreeMap<>();
        try (var stream = Files.walk(root)) {
            for (Path p : stream.filter(Files::isRegularFile).sorted().toList()) {
                String rel = root.relativize(p).toString().replace('\\', '/');
                map.put(rel, sha256Hex(Files.readAllBytes(p)));
            }
        }
        return map;
    }

    public static String sha256Hex(byte[] bytes) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return java.util.HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static void writeJsonForced(Path path, Object value) throws IOException {
        Files.createDirectories(path.getParent());
        byte[] bytes = MAPPER.writeValueAsBytes(value);
        try (FileChannel channel = FileChannel.open(
                path, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
    }

    private static void copyTree(Path source, Path target) throws IOException {
        Files.createDirectories(target);
        Files.walkFileTree(source, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                Files.createDirectories(target.resolve(source.relativize(dir).toString()));
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.copy(file, target.resolve(source.relativize(file).toString()),
                        StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static boolean runTaskkill(long pid) {
        try {
            Process tk = new ProcessBuilder("taskkill", "/F", "/T", "/PID", String.valueOf(pid))
                    .redirectErrorStream(true)
                    .start();
            tk.getInputStream().readAllBytes();
            return tk.waitFor(10, TimeUnit.SECONDS) && tk.exitValue() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static boolean isPidAlive(long pid) {
        return ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
    }

    private static int safeExitValue(Process p) {
        return p.isAlive() ? Integer.MIN_VALUE : p.exitValue();
    }

    public static String readLogTail(Path log) {
        try {
            if (!Files.exists(log)) return "<no log>";
            String text = new String(Files.readAllBytes(log), StandardCharsets.ISO_8859_1);
            return text.length() > 4000 ? text.substring(text.length() - 4000) : text;
        } catch (Exception e) {
            return "<unreadable: " + e + ">";
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    public static void deleteTreeQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            }
        } catch (IOException ignored) {
        }
    }
}
