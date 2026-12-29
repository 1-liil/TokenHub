package com.tokenhub.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Makes a running process able to answer "which source code am I?" (T3).
 *
 * <p>Why this exists: on 2026-12-01 the demo launcher served a jar built at 12:23
 * while the sources had been edited at 15:14. Every "I changed it, why is the
 * behaviour the same" investigation was worthless because the process itself had
 * no opinion about its own origin. {@code scripts/verify-build.sh} compares the
 * artifact on disk with the working tree; this class covers the other half — the
 * <em>process</em> that is already running, which is what actually serves requests.
 *
 * <p>Deliberately not implemented with {@code git-commit-id-plugin}: the build
 * machine cannot reach the plugin repository. Maven resource filtering on
 * {@code build-info.properties} produces the same information with no extra plugin.
 *
 * <p>Three states are reported distinctly, because conflating them is how people
 * end up trusting a number that means nothing:
 * <ul>
 *   <li>{@code filtered} — {@code scripts/build.sh} passed -Dgit.sha, the stamp is real</li>
 *   <li>{@code unfiltered} — {@code mvn package} was run directly, placeholders are still there</li>
 *   <li>{@code missing} — the resource is not on the classpath at all</li>
 * </ul>
 */
@Component
public class BuildInfo implements InfoContributor {

    private static final Logger log = LoggerFactory.getLogger(BuildInfo.class);

    private static final String RESOURCE = "build-info.properties";

    /** Where the numbers came from. Never guess between these three. */
    public enum Source { FILTERED, UNFILTERED, MISSING }

    private String sha = "unknown";
    private String branch = "unknown";
    private String dirty = "-1";
    private String buildTime = "unknown";
    private Source source = Source.MISSING;

    @PostConstruct
    public void load() {
        Properties props = new Properties();
        try (InputStream raw = new ClassPathResource(RESOURCE).getInputStream()) {
            // ISO-8859-1 is fine for these ASCII-only values and matches Properties.load semantics.
            props.load(new InputStreamReader(raw, StandardCharsets.ISO_8859_1));
        } catch (Exception e) {
            log.warn("[BUILD] {} not found on the classpath ({}). This artifact carries no build stamp.",
                    RESOURCE, e.getMessage());
            return;
        }

        sha = props.getProperty("build.git.sha", "unknown").trim();
        branch = props.getProperty("build.git.branch", "unknown").trim();
        dirty = props.getProperty("build.git.dirty", "-1").trim();
        buildTime = props.getProperty("build.time", "unknown").trim();

        // Two ways a stamp can be fake, and they need the same answer:
        //   - the placeholder survived  -> Maven did not filter at all
        //   - the value is "unknown"    -> Maven filtered, but with the pom default,
        //                                  i.e. nobody passed -Dgit.sha
        // Reporting "filtered, sha=unknown" would suggest a commit exists when it doesn't.
        if (sha.startsWith("@") || sha.endsWith("@") || "unknown".equals(sha)) {
            source = Source.UNFILTERED;
            sha = "unknown";
            branch = "unknown";
            dirty = "-1";
            buildTime = "unknown";
            log.warn("[BUILD] no commit id was injected into {}. This jar was produced by a plain "
                    + "`mvn package`, not by scripts/build.sh, so it cannot be traced back to a commit. "
                    + "Run scripts/build.sh instead.", RESOURCE);
            return;
        }

        source = Source.FILTERED;
        log.info("[BUILD] sha={} branch={} dirtyFiles={} builtAt={} source={}",
                sha, branch, dirty, buildTime, source);
        if (!"0".equals(dirty)) {
            log.warn("[BUILD] this artifact was built from a tree with {} changed file(s); "
                    + "it is not reproducible from {} alone.", dirty, sha);
        }
    }

    @Override
    public void contribute(Info.Builder builder) {
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("sha", sha);
        detail.put("branch", branch);
        detail.put("dirtyFiles", dirty);
        detail.put("builtAt", buildTime);
        detail.put("source", source.name().toLowerCase());
        builder.withDetail("build", detail);
    }

    // ---- accessors, mainly for tests and for the startup banner ----

    public String getSha() {
        return sha;
    }

    public String getBranch() {
        return branch;
    }

    public String getDirty() {
        return dirty;
    }

    public String getBuildTime() {
        return buildTime;
    }

    public Source getSource() {
        return source;
    }
}
