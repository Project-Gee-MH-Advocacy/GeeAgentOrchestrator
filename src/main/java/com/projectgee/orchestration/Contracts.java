package com.projectgee.orchestration;

import com.projectgee.orchestration.AgentOrchestrator.Draft;
import com.projectgee.orchestration.AgentOrchestrator.Passage;
import com.projectgee.orchestration.AgentOrchestrator.Selection;
import com.projectgee.orchestration.AgentOrchestrator.Verdict;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** Structural checks complement the caller's authorization and the checker's semantic review. */
final class Contracts {
    private static final Set<String> STYLES = Set.of("next", "plain", "words", "written");
    private static final Pattern PASSAGE_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}:[1-9][0-9]{0,5}");
    private static final Pattern EDITION = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    private static final int MAX_CLAIMS = 12;

    private Contracts() {}

    static boolean valid(Selection choice) {
        return choice != null && choice.intent() >= 0 && choice.intent() < 9
                && unique(choice.topics(), 8)
                && choice.topics().stream().allMatch(id -> id >= 0 && id <= 9999)
                && choice.style() != null && STYLES.contains(choice.style())
                && choice.edition() != null && EDITION.matcher(choice.edition()).matches();
    }

    static boolean matches(Selection choice, List<Passage> evidence) {
        if (evidence.isEmpty() || evidence.size() > 128) {
            return false;
        }
        Set<String> ids = new HashSet<>();
        Set<String> sources = new HashSet<>();
        for (Passage passage : evidence) {
            if (!choice.edition().equals(passage.edition()) || passage.id() == null
                    || !PASSAGE_ID.matcher(passage.id()).matches() || !ids.add(passage.id())
                    || !text(passage.text(), 720)) {
                return false;
            }
            sources.add(source(passage.id()));
        }
        return sources.size() <= 7;
    }

    static boolean cites(Draft draft, List<Passage> evidence) {
        if (draft == null || !unique(draft.citations(), 3)
                || draft.segments().isEmpty() || draft.segments().size() > MAX_CLAIMS
                || !text(draft.ask(), 195) || !draft.ask().endsWith("?")) {
            return false;
        }
        return draft.segments().stream().allMatch(segment -> text(segment, 580))
                && String.join(" ", draft.segments()).length() <= 580
                && evidence.stream().map(passage -> source(passage.id())).toList().containsAll(draft.citations());
    }

    static boolean covers(Verdict verdict, Draft draft, List<Passage> evidence) {
        if (verdict == null || !verdict.accepted() || verdict.totalClaims() < 1
                || verdict.totalClaims() > MAX_CLAIMS || verdict.supportedClaims() != verdict.totalClaims()
                || verdict.passageIds().isEmpty() || verdict.passageIds().size() > verdict.totalClaims()) {
            return false;
        }
        List<String> available = evidence.stream().map(Passage::id).toList();
        if (!available.containsAll(verdict.passageIds())) {
            return false;
        }
        Set<String> supported = new HashSet<>();
        verdict.passageIds().forEach(id -> supported.add(source(id)));
        return supported.equals(new HashSet<>(draft.citations()));
    }

    private static String source(String id) {
        return id.substring(0, id.indexOf(':'));
    }

    private static boolean unique(List<?> values, int max) {
        return !values.isEmpty() && values.size() <= max && new HashSet<>(values).size() == values.size();
    }

    private static boolean text(String value, int limit) {
        return value != null && value.length() <= limit && !value.isBlank();
    }
}
