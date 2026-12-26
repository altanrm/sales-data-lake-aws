package com.altanarmagan.datalake;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Test;

class SchemaTest {

    @Test
    void spellingsOfTheSameCityShareOneKey() {
        for (String name : List.of("İstanbul", "istanbul", "ISTANBUL", "  istanbul ", "Istanbul")) {
            assertEquals("istanbul", Schema.cityKey(name), name);
        }
        assertEquals("eskisehir", Schema.cityKey("ESKİŞEHİR"));
        assertEquals("diyarbakir", Schema.cityKey("Diyarbakır"));
    }

    @Test
    void knownCitiesGetTheirOfficialSpelling() {
        assertEquals("İstanbul", Schema.normalizeCity("  istanbul "));
        assertEquals("İzmir", Schema.normalizeCity("IZMIR"));
        assertEquals("Eskişehir", Schema.normalizeCity("eskisehir"));
    }

    @Test
    void unknownCitiesAreOnlyTrimmed() {
        assertEquals("Mardin", Schema.normalizeCity("  Mardin  "));
        assertEquals("New   York".replaceAll("\\s+", " "), Schema.normalizeCity(" New   York "));
    }

    @Test
    void every14CitiesHasADistinctKey() {
        assertEquals(Schema.CITIES.size(), Schema.CITIES.stream().map(Schema::cityKey).distinct().count());
    }

    @Test
    void parquetSchemaHasTheSameColumnsAsTheGlueTable() {
        List<String> parquetColumns = Schema.PARQUET_SCHEMA.getFields().stream().map(Type::getName).toList();
        assertEquals(List.copyOf(Schema.GLUE_COLUMNS.keySet()), parquetColumns);
    }
}
