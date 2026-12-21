import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.springframework.beans.factory.annotation.Value;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import reciter.algorithm.cluster.article.scorer.ReCiterArticleScorer;
import reciter.algorithm.evidence.targetauthor.name.strategy.ScoreByNameStrategy;
import reciter.engine.StrategyParameters;
import reciter.engine.analysis.evidence.AuthorNameEvidence;
import reciter.model.article.ReCiterArticle;
import reciter.model.article.ReCiterArticleAuthors;
import reciter.model.article.ReCiterAuthor;
import reciter.model.identity.AuthorName;
import reciter.model.identity.Identity;
import reciter.utils.AuthorNameSanitizationUtils;

/**
 * Scores name pairs with ReCiter's own classes. Contains no scoring logic of its own.
 *
 * Usage: java -cp ... NameScoreHarness.java cases.json scored.json [primary]
 *
 * Input: JSON list of {first, middle, last, fore, article_last}; middle may be null.
 * One identity name is scored per case. By default it is supplied as an alternate name, because
 * ReCiter splits a PRIMARY name holding quotes or parentheses into two candidate names. The
 * optional third argument supplies it as the primary name instead, to check the two agree.
 *
 * The name-frequency table is not loaded, so the first-name-frequency bonus that ReCiter adds to
 * the modifier score in production is NOT included.
 */
public class NameScoreHarness {

    public static void main(String[] args) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        boolean asPrimary = args.length > 2 && args[2].equals("primary");
        StrategyParameters parameters = parametersFromProperties();
        ReCiterArticleScorer.strategyParameters = parameters;
        AuthorNameSanitizationUtils sanitizer = new AuthorNameSanitizationUtils(parameters);
        ScoreByNameStrategy strategy = new ScoreByNameStrategy();

        List<Map<String, Object>> results = new ArrayList<>();
        for (JsonNode row : mapper.readTree(new File(args[0]))) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (String key : new String[] {"first", "middle", "last", "fore", "article_last"}) {
                result.put(key, text(row, key));
            }
            try {
                score(row, asPrimary, sanitizer, strategy, result);
            } catch (RuntimeException e) {
                result.put("error", e.toString());
            }
            results.add(result);
        }
        mapper.writeValue(new File(args[1]), results);
    }

    private static void score(JsonNode row, boolean asPrimary, AuthorNameSanitizationUtils sanitizer,
            ScoreByNameStrategy strategy, Map<String, Object> result) {
        AuthorName identityName = new AuthorName();
        identityName.setFirstName(text(row, "first"));
        identityName.setMiddleName(text(row, "middle"));
        identityName.setLastName(text(row, "last"));
        Identity identity = new Identity();
        if (asPrimary) {
            identity.setPrimaryName(identityName);
        } else {
            identity.setAlternateNames(List.of(identityName));
        }
        identity.setSanitizedNames(sanitizer.sanitizeIdentityAuthorNames(identity));

        // Same construction as ArticleTranslator: blank forename becomes null, no middle name.
        String fore = text(row, "fore");
        AuthorName byline = new AuthorName(fore == null || fore.isBlank() ? null : fore, null, text(row, "article_last"));
        ReCiterAuthor author = new ReCiterAuthor(byline, null);
        author.setTargetAuthor(true);
        ReCiterArticleAuthors authors = new ReCiterArticleAuthors();
        authors.addAuthor(author);
        ReCiterArticle article = new ReCiterArticle(1L);
        article.setArticleCoAuthors(authors);
        authors.setSanitizedAuthorMap(sanitizer.sanitizeArticleAuthorNames(article));

        strategy.executeStrategy(List.of(article), identity);

        AuthorNameEvidence e = article.getAuthorNameEvidence();
        result.put("nameMatchFirstType", e.getNameMatchFirstType());
        result.put("nameMatchFirstScore", e.getNameMatchFirstScore());
        result.put("nameMatchMiddleType", e.getNameMatchMiddleType());
        result.put("nameMatchMiddleScore", e.getNameMatchMiddleScore());
        result.put("nameMatchModifierType", e.getNameMatchModifier());
        result.put("nameMatchModifierScore", e.getNameMatchModifierScore());
        result.put("nameMatchLastType", e.getNameMatchLastType());
        result.put("nameMatchLastScore", e.getNameMatchLastScore());
        result.put("total", e.getNameMatchFirstScore() + e.getNameMatchMiddleScore() + e.getNameMatchModifierScore());
    }

    /** Fills the name-scoring fields from application.properties, using their own @Value keys. */
    private static StrategyParameters parametersFromProperties() throws Exception {
        Properties properties = new Properties();
        properties.load(NameScoreHarness.class.getResourceAsStream("/application.properties"));
        StrategyParameters parameters = new StrategyParameters();
        for (Field field : StrategyParameters.class.getDeclaredFields()) {
            Value value = field.getAnnotation(Value.class);
            if (value == null || !field.getName().startsWith("name")) {
                continue;
            }
            String key = value.value().replaceAll("^\\$\\{([^:}]*).*$", "$1");
            String setting = properties.getProperty(key);
            if (setting == null) {
                throw new IllegalStateException("application.properties has no " + key);
            }
            field.setAccessible(true);
            if (field.getType() == double.class) {
                field.setDouble(parameters, Double.parseDouble(setting.trim()));
            } else if (field.getType() == String.class) {
                field.set(parameters, setting);
            }
        }
        return parameters;
    }

    private static String text(JsonNode row, String key) {
        JsonNode value = row.get(key);
        return value == null || value.isNull() ? null : value.asText();
    }
}
