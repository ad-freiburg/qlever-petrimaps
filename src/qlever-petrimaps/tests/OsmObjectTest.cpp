#include <cmath>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <functional>
#include <fstream>
#include <iostream>
#include <iomanip>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <osmium/io/pbf_input.hpp>
#include <osmium/io/xml_input.hpp>
#include <osmium/io/reader.hpp>
#include <osmium/visitor.hpp>

#include "qlever-petrimaps/Misc.h"

namespace {

using Row = std::vector<std::pair<std::string, std::string>>;

void expect(bool condition, const std::string& message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

void expectContains(const std::string& haystack,
                    const std::string& needle,
                    const std::string& message) {
  expect(haystack.find(needle) != std::string::npos, message);
}

void expectRuntimeError(const std::function<void()>& fn,
                        const std::string& message) {
  try {
    fn();
  } catch (const std::runtime_error&) {
    return;
  }
  throw std::runtime_error(message);
}

void expectNotContains(const std::string& haystack,
                       const std::string& needle,
                       const std::string& message) {
  expect(haystack.find(needle) == std::string::npos, message);
}

std::string readFixture(const std::string& fileName) {
  std::ifstream input(fileName);
  expect(input.good(), "could not open fixture: " + fileName);

  return std::string(std::istreambuf_iterator<char>(input),
                     std::istreambuf_iterator<char>());
}

std::string fixedOsmTsvRow(
    const std::vector<std::string>& cells) {
  expect(cells.size() == 17,
         "fixed OSM TSV test row must have 17 cells");

  std::ostringstream out;

  for (size_t i = 0; i < cells.size(); ++i) {
    if (i != 0) {
      out << '\t';
    }

    out << cells[i];
  }

  out << '\n';
  return out.str();
}

void expectInvalidArgument(const std::function<void()>& fn,
                           const std::string& message) {
  try {
    fn();
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error(message);
}

void testGroupsRowsByOsmId() {
  std::vector<Row> rows = {
    {{"osm_id", "osmnode:2"},
     {"a", "osmkey:amenity"},
     {"b", "cafe"},
     {"hasgeometry", "POINT(7 47)"}},
    {{"osm_id", "osmway:1"},
     {"a", "osmkey:building"},
     {"b", "yes"},
     {"hasgeometry", "POLYGON((0 0,1 0,1 1,0 0))"}},
    {{"osm_id", "osmway:1"},
     {"a", "osmkey:name"},
     {"b", "Town Hall"},
     {"hasgeometry", "POLYGON((0 0,1 0,1 1,0 0))"}}};

  const auto objects = petrimaps::osmObjectsFromTsvRows(rows);

  expect(objects[0].id == "osmnode:2", "unexpected first object id");
  expect(objects[0].type == "node", "unexpected first object type");
  expect(objects[0].tags.at("amenity") == "cafe", "missing amenity tag");

  expect(objects[1].id == "osmway:1", "unexpected second object id");
  expect(objects[1].type == "way", "unexpected second object type");
  expect(objects[1].tags.at("building") == "yes", "missing building tag");
  expect(objects[1].tags.at("name") == "Town Hall", "missing name tag");
}

void testNormalizesQuestionMarkColumns() {
  std::vector<Row> rows = {{{"?osm_id", "https://www.openstreetmap.org/node/3"},
                            {"?a", "osmkey:name"},
                            {"?b", "\"Cafe Central\""},
                            {"?hasgeometry", "POINT(7 47)"}}};

  const auto objects = petrimaps::osmObjectsFromTsvRows(rows);

  expect(objects.size() == 1, "expected one object");
  expect(objects[0].id == "https://www.openstreetmap.org/node/3",
         "unexpected id");
  expect(objects[0].type == "node", "unexpected type");
  expect(objects[0].tags.at("name") == "Cafe Central",
         "literal tag value was not normalized");
  expect(objects[0].wkt == "POINT(7 47)", "literal WKT was not normalized");
}

void testNormalizesSparqlLiteralValues() {
  expect(petrimaps::normalizeSparqlLiteralValue("\"ferry_terminal\"") ==
             "ferry_terminal",
         "plain RDF literal was not normalized");
  expect(petrimaps::normalizeSparqlLiteralValue("\"Fähre \\\"Johanna\\\"\"") ==
             "Fähre \"Johanna\"",
         "escaped literal quote was not normalized");
  expect(petrimaps::normalizeSparqlLiteralValue("\"first\\nsecond\\tvalue\"") ==
             "first\nsecond\tvalue",
         "escaped literal whitespace was not normalized");
  expect(petrimaps::normalizeSparqlLiteralValue("\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>") ==
             "42",
         "datatype suffix was not removed");
  expect(petrimaps::normalizeSparqlLiteralValue("\"Hallo\"@de") == "Hallo",
         "language suffix was not removed");
  expect(petrimaps::normalizeSparqlLiteralValue("<https://example.org/value>") ==
             "<https://example.org/value>",
         "IRI must remain unchanged");
  expect(petrimaps::normalizeSparqlLiteralValue("\"unterminated") ==
             "\"unterminated",
         "unterminated literal must remain unchanged");
  expect(petrimaps::normalizeSparqlLiteralValue("\"hello\"unexpected") ==
             "\"hello\"unexpected",
         "literal with an invalid suffix must remain unchanged");
}

void testNormalizesOsmKeyIris() {
  std::vector<Row> rows = {
      {{"osm_id", "osmway:4"},
       {"a", "<https://www.openstreetmap.org/wiki/Key:building>"},
       {"b", "yes"},
       {"hasgeometry", "LINESTRING(7 47,8 48)"}},
      {{"osm_id", "osmway:4"},
       {"a", "http://www.openstreetmap.org/wiki/Key:name"},
       {"b", "Library"},
       {"hasgeometry", "LINESTRING(7 47,8 48)"}}};

  const auto objects = petrimaps::osmObjectsFromTsvRows(rows);

  expect(objects.size() == 1, "expected one object");
  expect(objects[0].tags.at("building") == "yes", "missing building tag");
  expect(objects[0].tags.at("name") == "Library", "missing name tag");
}

void testRejectsConflictingWkt() {
  std::vector<Row> rows = {
      {{"osm_id", "osmway:5"},
       {"a", "osmkey:building"},
       {"b", "yes"},
       {"hasgeometry", "LINESTRING(7 47,8 48)"}},
      {{"osm_id", "osmway:5"},
       {"a", "osmkey:name"},
       {"b", "Conflict"},
       {"hasgeometry", "LINESTRING(7 47,9 49)"}}};

  expectRuntimeError(
      [&rows]() { petrimaps::osmObjectsFromTsvRows(rows); },
      "expected conflicting WKT geometries to throw");
}

void testRejectsConflictingTagValue() {
  std::vector<Row> rows = {
      {{"osm_id", "osmway:6"},
       {"a", "osmkey:building"},
       {"b", "yes"},
       {"hasgeometry", "LINESTRING(7 47,8 48)"}},
      {{"osm_id", "osmway:6"},
       {"a", "osmkey:building"},
       {"b", "no"},
       {"hasgeometry", "LINESTRING(7 47,8 48)"}}};

  expectRuntimeError(
      [&rows]() { petrimaps::osmObjectsFromTsvRows(rows); },
      "expected conflicting tag values to throw");
}

void testRejectsUnorderedOsmIds() {
  petrimaps::OsmResultReader reader(
      [](const petrimaps::OsmObject&) {});
  const std::string tsv =
      "?osm_id\t?a\t?b\t?hasgeometry\n"
      "osmway:7\tosmkey:highway\tservice\tLINESTRING(7 47,8 48)\n"
      "osmnode:8\tosmkey:amenity\tbench\tPOINT(7 47)\n";

  expectRuntimeError(
      [&reader, &tsv]() { reader.parse(tsv.data(), tsv.size()); },
      "expected unordered OSM IDs to throw");
}

void testStreamingReaderAcrossChunks() {
  std::vector<petrimaps::OsmObject> objects;
  petrimaps::OsmResultReader reader(
      [&objects](const petrimaps::OsmObject& object) {
        objects.push_back(object);
      });

  const std::string chunk1 =
      "?osm_id\t?a\t?b\t?hasgeometry\n"
      "osmnode:8\tosmkey:amenity\tbench\tPOINT(7 47)\n"
      "osmway:7\tosmkey:building\tyes\tLINE";
  const std::string chunk2 =
      "STRING(7 47,8 48)\n";

  reader.parse(chunk1.data(), chunk1.size());
  reader.parse(chunk2.data(), chunk2.size());
  reader.finish();

  expect(objects.size() == 2, "expected two streamed objects");
  expect(objects[0].id == "osmnode:8", "unexpected streamed node id");
  expect(objects[0].tags.at("amenity") == "bench",
         "missing streamed amenity tag");
  expect(objects[1].id == "osmway:7", "unexpected streamed way id");
  expect(objects[1].tags.at("building") == "yes",
         "missing streamed building tag");
}

void testStreamingReaderNormalizesLiteralValues() {
  std::vector<petrimaps::OsmObject> objects;
  petrimaps::OsmResultReader reader(
      [&objects](const petrimaps::OsmObject& object) {
        objects.push_back(object);
      });

  const std::string chunk1 =
      "?osm_id\t?a\t?b\t?hasgeometry\n"
      "osmnode:9\tosmkey:name\t\"Fähre ";
  const std::string chunk2 =
      "\\\"Johanna\\\"\"\tPOINT(7 47)\n";

  reader.parse(chunk1.data(), chunk1.size());
  reader.parse(chunk2.data(), chunk2.size());
  reader.finish();

  expect(objects.size() == 1, "expected one streamed literal object");
  expect(objects[0].tags.at("name") == "Fähre \"Johanna\"",
         "streaming reader did not normalize literal value");
}

void testStreamingReaderGroupsRowsByOsmId() {
  std::vector<petrimaps::OsmObject> objects;
  petrimaps::OsmResultReader reader(
      [&objects](const petrimaps::OsmObject& object) {
        objects.push_back(object);
      });

  const std::string chunk1 =
      "?osm_id\t?a\t?b\t?hasgeometry\n"
      "osmnode:19\tosmkey:amenity\t\"bench\"\tPOINT(7 47)\n"
      "osmway:18\tosmkey:building\t\"yes\"\tPOLYGON((0 0,1 0,";
  const std::string chunk2 =
      "1 1,0 0))\n"
      "osmway:18\tosmkey:name\t\"Library\"\t"
      "POLYGON((0 0,1 0,1 1,0 0))\n";

  reader.parse(chunk1.data(), chunk1.size());
  reader.parse(chunk2.data(), chunk2.size());
  reader.finish();

  expect(objects.size() == 2, "expected two grouped streamed objects");
  expect(objects[0].id == "osmnode:19", "unexpected grouped streamed node id");
  expect(objects[0].tags.at("amenity") == "bench",
         "missing grouped streamed amenity tag");
  expect(objects[1].id == "osmway:18", "unexpected grouped streamed way id");
  expect(objects[1].tags.at("building") == "yes",
         "missing grouped streamed building tag");
  expect(objects[1].tags.at("name") == "Library",
         "missing grouped streamed name tag");
}

void testConvertsWktToOsmPrimitives() {
  std::vector<petrimaps::OsmObject> objects;

  petrimaps::OsmObject point;
  point.id = "osmnode:9";
  point.type = "node";
  point.tags["name"] = "Point";
  point.wkt = "POINT(7 47)";
  objects.push_back(point);

  petrimaps::OsmObject line;
  line.id = "osmway:10";
  line.type = "way";
  line.tags["highway"] = "residential";
  line.wkt = "LINESTRING(7 47,8 48)";
  objects.push_back(line);

  const auto store = petrimaps::osmPrimitivesFromOsmObjects(objects);

  expect(store.getNodes().size() == 3, "unexpected number of generated nodes");
  expect(store.getWays().size() == 1, "unexpected number of generated ways");
  expect(store.getNodes()[0].id == -1, "unexpected generated point id");
  expect(store.getNodes()[0].tags.at("name") == "Point", "missing point tag");
  expect(store.getWays()[0].id == -1000000001, "unexpected line way id");
  expect(store.getWays()[0].nodeRefs.size() == 2, "unexpected line node refs");
  expect(store.getWays()[0].tags.at("highway") == "residential",
         "missing line tag");
}

void testPrimitiveBuilderKeepsIdsAcrossObjects() {
  petrimaps::OsmPrimitiveBuilder builder;
  petrimaps::OsmPrimitiveStore store;

  petrimaps::OsmObject point;
  point.id = "osmnode:10";
  point.wkt = "POINT(7 47)";
  builder.append(point, &store);

  petrimaps::OsmObject line;
  line.id = "osmway:11";
  line.wkt = "LINESTRING(7 47,8 48)";
  builder.append(line, &store);

  expect(store.getNodes().size() == 3, "unexpected number of builder nodes");
  expect(store.getNodes()[0].id == -1, "unexpected first builder node id");
  expect(store.getNodes()[1].id == -2, "unexpected second builder node id");
  expect(store.getNodes()[2].id == -3, "unexpected third builder node id");
  expect(store.getWays().size() == 1, "expected one builder way");
  expect(store.getWays()[0].id == -1000000001,
         "unexpected builder way id");
}

void testConvertsSimplePolygonToWay() {
  petrimaps::OsmObject polygon;
  polygon.id = "osmway:14";
  polygon.tags["building"] = "yes";
  polygon.wkt = "POLYGON((7 47,8 47,8 48,7 47))";

  const auto store = petrimaps::osmPrimitivesFromOsmObjects({polygon});

  expect(store.getWays().size() == 1, "expected one polygon way");
  expect(store.getWays()[0].id == -1000000001,
         "unexpected polygon way id");
  expect(store.getWays()[0].nodeRefs.size() == 4,
         "unexpected polygon node-reference count");
  expect(store.getWays()[0].tags.at("building") == "yes",
         "missing polygon tag");
  expect(store.getRelations().empty(),
         "simple polygon must not create a relation");
  expect(store.getWays()[0].nodeRefs.front() == store.getWays()[0].nodeRefs.back(),
         "simple polygon way must reuse its first node reference to close");
}

void testConvertsPolygonWithHoleToMultipolygonRelation() {
  petrimaps::OsmObject polygon;
  polygon.id = "osmway:15";
  polygon.tags["building"] = "yes";
  polygon.wkt =
      "POLYGON((7 47,9 47,9 49,7 47),"
      "(7.5 47.5,8 47.5,7.5 48,7.5 47.5))";

  const auto store = petrimaps::osmPrimitivesFromOsmObjects({polygon});

  expect(store.getWays().size() == 2,
         "polygon with one hole should create outer and inner ways");
  expect(store.getRelations().size() == 1,
         "polygon with one hole should create one multipolygon relation");

  const auto& outerWay = store.getWays()[0];
  const auto& innerWay = store.getWays()[1];
  const auto& relation = store.getRelations()[0];

  expect(outerWay.tags.empty(), "outer member way must be untagged");
  expect(innerWay.tags.empty(), "inner member way must be untagged");

  expect(outerWay.nodeRefs.front() == outerWay.nodeRefs.back(),
         "outer way must be closed");
  expect(innerWay.nodeRefs.front() == innerWay.nodeRefs.back(),
         "inner way must be closed");

  expect(relation.id == -2000000001, "unexpected multipolygon relation ID");
  expect(relation.members.size() == 2,
         "multipolygon relation should have two members");

  expect(relation.members[0].type == "way",
         "outer member must reference a way");
  expect(relation.members[0].ref == outerWay.id,
         "outer member must reference the outer way");
  expect(relation.members[0].role == "outer",
         "outer member must have outer role");

  expect(relation.members[1].type == "way",
         "inner member must reference a way");
  expect(relation.members[1].ref == innerWay.id,
         "inner member must reference the inner way");
  expect(relation.members[1].role == "inner",
         "inner member must have inner role");

  expect(relation.tags.at("type") == "multipolygon",
         "relation must have type=multipolygon");
  expect(relation.tags.at("building") == "yes",
         "relation must keep the original object tags");
  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "<relation", "missing multipolygon relation XML");
  expectContains(xml, "role=\"outer\"", "missing outer member XML role");
  expectContains(xml, "role=\"inner\"", "missing inner member XML role");
  expectContains(xml, "v=\"multipolygon\"",
                 "missing type=multipolygon XML tag");
  expectContains(xml, "k=\"building\"", "missing original relation tag XML");
}

void testWritesOsmXml() {
  std::vector<petrimaps::OsmObject> objects;

  petrimaps::OsmObject point;
  point.id = "osmnode:12";
  point.type = "node";
  point.tags["name"] = "Point";
  point.wkt = "POINT(7 47)";
  objects.push_back(point);

  petrimaps::OsmObject line;
  line.id = "osmway:13";
  line.type = "way";
  line.tags["highway"] = "service";
  line.wkt = "LINESTRING(7 47,8 48)";
  objects.push_back(line);

  const auto store = petrimaps::osmPrimitivesFromOsmObjects(objects);

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expect(xml.find("<osm") != std::string::npos, "missing osm root");
  expect(xml.find("<node") != std::string::npos, "missing node element");
  expect(xml.find("<way") != std::string::npos, "missing way element");
  expect(xml.find("qlever-petrimaps") != std::string::npos,
         "missing generator attribute");
  expect(xml.find("name") != std::string::npos, "missing node tag");
  expect(xml.find("highway") != std::string::npos, "missing way tag");
}

void testWritesOsmNodeToPbf() {
  const std::string fileName =
      "/tmp/qlever-petrimaps-node-test.osm.pbf";

  std::remove(fileName.c_str());

  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmNode node;
  node.id = 1;
  node.lon = 7.0;
  node.lat = 47.0;
  node.tags["name"] = "PBF node";
  node.metadata.hasVersion = true;
  node.metadata.version = 11;
  node.metadata.hasTimestamp = true;
  node.metadata.timestamp = "2020-01-02T03:04:05Z";
  node.metadata.hasChangeset = true;
  node.metadata.changeset = 101;
  node.metadata.hasUid = true;
  node.metadata.uid = 1001;
  node.metadata.hasUser = true;
  node.metadata.user = "pbf-user";
  store.insertNode(node);

  petrimaps::writeOsmPbfFile(store, fileName);

    std::ifstream input(fileName, std::ios::binary);
  expect(input.good(), "PBF writer did not create an output file");
  input.close();

  struct PbfNodeCollector : osmium::handler::Handler {
    size_t count = 0;
    int64_t id = 0;
    double lon = 0.0;
    double lat = 0.0;
    uint64_t version = 0;
    std::string timestamp;
    uint64_t changesetId = 0;
    uint64_t uid = 0;
    std::string user;
    std::string name;

    void node(const osmium::Node& value) {
      ++count;
      id = value.id();
      lon = value.location().lon();
      lat = value.location().lat();
      version = value.version();
      timestamp = value.timestamp().to_iso();
      changesetId = value.changeset();
      uid = value.uid();
      user = value.user();

      for (const auto& tag : value.tags()) {
        if (std::string(tag.key()) == "name") {
          name = tag.value();
        }
      }
    }
  };

  PbfNodeCollector collector;
  osmium::io::Reader reader(
      fileName, osmium::osm_entity_bits::node);

  while (osmium::memory::Buffer buffer = reader.read()) {
    osmium::apply(buffer, collector);
  }

  reader.close();

  expect(collector.count == 1,
         "PBF output does not contain exactly one node");
  expect(collector.id == 1, "PBF node ID changed");
  expect(collector.lon == 7.0 && collector.lat == 47.0,
         "PBF node coordinates changed");
  expect(collector.name == "PBF node",
         "PBF node tag was not preserved");
  expect(collector.version == 11,
         "PBF node version metadata was not preserved");
  expect(collector.timestamp == "2020-01-02T03:04:05Z",
         "PBF node timestamp metadata was not preserved");
  expect(collector.changesetId == 101,
         "PBF node changeset metadata was not preserved");
  expect(collector.uid == 1001,
         "PBF node uid metadata was not preserved");
  expect(collector.user == "pbf-user",
         "PBF node user metadata was not preserved");
  std::remove(fileName.c_str());
}

void testWritesOsmWayToPbf() {
  const std::string fileName =
      "/tmp/qlever-petrimaps-way-test.osm.pbf";

  std::remove(fileName.c_str());

  petrimaps::OsmPrimitiveStore store;
  store.insertNode({1, 7.0, 47.0, {}, {}});
  store.insertNode({2, 8.0, 48.0, {}, {}});

  petrimaps::OsmWay way;
  way.id = 10;
  way.nodeRefs = {1, 2, 1};
  way.tags["highway"] = "service";
  way.metadata.hasVersion = true;
  way.metadata.version = 12;
  way.metadata.hasTimestamp = true;
  way.metadata.timestamp = "2020-01-02T03:04:06Z";
  way.metadata.hasChangeset = true;
  way.metadata.changeset = 102;
  way.metadata.hasUid = true;
  way.metadata.uid = 1002;
  way.metadata.hasUser = true;
  way.metadata.user = "pbf-way-user";
  store.insertWay(way);

  petrimaps::writeOsmPbfFile(store, fileName);

  struct PbfWayCollector : osmium::handler::Handler {
    size_t count = 0;
    int64_t id = 0;
    std::vector<int64_t> nodeRefs;
    uint64_t version = 0;
    std::string timestamp;
    uint64_t changesetId = 0;
    uint64_t uid = 0;
    std::string user;
    std::string highway;

    void way(const osmium::Way& value) {
      ++count;
      id = value.id();
      version = value.version();
      timestamp = value.timestamp().to_iso();
      changesetId = value.changeset();
      uid = value.uid();
      user = value.user();

      for (const auto& nodeRef : value.nodes()) {
        nodeRefs.push_back(nodeRef.ref());
      }

      for (const auto& tag : value.tags()) {
        if (std::string(tag.key()) == "highway") {
          highway = tag.value();
        }
      }
    }
  };

  PbfWayCollector collector;
  osmium::io::Reader reader(
      fileName, osmium::osm_entity_bits::way);

  while (osmium::memory::Buffer buffer = reader.read()) {
    osmium::apply(buffer, collector);
  }

  reader.close();

  expect(collector.count == 1,
         "PBF output does not contain exactly one way");
  expect(collector.id == 10, "PBF way ID changed");
  expect(collector.nodeRefs == std::vector<int64_t>({1, 2, 1}),
         "PBF way node-reference order changed");
  expect(collector.highway == "service",
         "PBF way tag was not preserved");
  expect(collector.version == 12,
         "PBF way version metadata was not preserved");
  expect(collector.timestamp == "2020-01-02T03:04:06Z",
         "PBF way timestamp metadata was not preserved");
  expect(collector.changesetId == 102,
         "PBF way changeset metadata was not preserved");
  expect(collector.uid == 1002,
         "PBF way uid metadata was not preserved");
  expect(collector.user == "pbf-way-user",
         "PBF way user metadata was not preserved");

  std::remove(fileName.c_str());
}

void testWritesOsmRelationToPbf() {
  const std::string fileName =
      "/tmp/qlever-petrimaps-relation-test.osm.pbf";

  std::remove(fileName.c_str());

  petrimaps::OsmPrimitiveStore store;
  store.insertNode({1, 7.0, 47.0, {}, {}});

  petrimaps::OsmWay way;
  way.id = 10;
  way.nodeRefs = {1, 1};
  store.insertWay(way);

  petrimaps::OsmRelation nestedRelation;
  nestedRelation.id = 20;
  nestedRelation.tags["type"] = "route";
  store.insertRelation(nestedRelation);

  petrimaps::OsmRelation relation;
  relation.id = 30;
  relation.members.push_back({"node", 1, "label"});
  relation.members.push_back({"way", 10, "outer"});
  relation.members.push_back({"relation", 20, "subarea"});
  relation.tags["type"] = "multipolygon";
  relation.metadata.hasVersion = true;
  relation.metadata.version = 13;
  relation.metadata.hasTimestamp = true;
  relation.metadata.timestamp = "2020-01-02T03:04:07Z";
  relation.metadata.hasChangeset = true;
  relation.metadata.changeset = 103;
  relation.metadata.hasUid = true;
  relation.metadata.uid = 1003;
  relation.metadata.hasUser = true;
  relation.metadata.user = "pbf-relation-user";
  store.insertRelation(relation);

  petrimaps::writeOsmPbfFile(store, fileName);

  struct PbfRelationCollector : osmium::handler::Handler {
    size_t count = 0;
    bool foundRootRelation = false;
    std::vector<osmium::item_type> memberTypes;
    std::vector<int64_t> memberRefs;
    std::vector<std::string> memberRoles;
    uint64_t version = 0;
    std::string timestamp;
    uint64_t changesetId = 0;
    uint64_t uid = 0;
    std::string user;
    std::string type;

    void relation(const osmium::Relation& value) {
      ++count;

      if (value.id() != 30) {
        return;
      }

      foundRootRelation = true;
      version = value.version();
      timestamp = value.timestamp().to_iso();
      changesetId = value.changeset();
      uid = value.uid();
      user = value.user();

      for (const auto& member : value.members()) {
        memberTypes.push_back(member.type());
        memberRefs.push_back(member.ref());
        memberRoles.push_back(member.role());
      }

      for (const auto& tag : value.tags()) {
        if (std::string(tag.key()) == "type") {
          type = tag.value();
        }
      }
    }
  };

  PbfRelationCollector collector;
  osmium::io::Reader reader(
      fileName, osmium::osm_entity_bits::relation);

  while (osmium::memory::Buffer buffer = reader.read()) {
    osmium::apply(buffer, collector);
  }

  reader.close();

  expect(collector.count == 2,
         "PBF output does not contain both relations");
  expect(collector.foundRootRelation,
         "PBF output does not contain the root relation");
  expect(
      collector.memberTypes ==
          std::vector<osmium::item_type>({
              osmium::item_type::node,
              osmium::item_type::way,
              osmium::item_type::relation}),
      "PBF relation member types changed");
  expect(collector.memberRefs == std::vector<int64_t>({1, 10, 20}),
         "PBF relation member references changed");
  expect(
      collector.memberRoles ==
          std::vector<std::string>({"label", "outer", "subarea"}),
      "PBF relation member roles changed");
  expect(collector.type == "multipolygon",
         "PBF relation type tag was not preserved");
  expect(collector.version == 13,
         "PBF relation version metadata was not preserved");
  expect(collector.timestamp == "2020-01-02T03:04:07Z",
         "PBF relation timestamp metadata was not preserved");
  expect(collector.changesetId == 103,
         "PBF relation changeset metadata was not preserved");
  expect(collector.uid == 1003,
         "PBF relation uid metadata was not preserved");
  expect(collector.user == "pbf-relation-user",
         "PBF relation user metadata was not preserved");

  std::remove(fileName.c_str());
}

void testWritesOsmMetadataToXml() {
  petrimaps::OsmPrimitiveStore store;

  petrimaps::OsmNode node;
  node.id = 1;
  node.lon = 7.0;
  node.lat = 47.0;
  node.tags["name"] = "Metadata node";
  node.metadata.hasVersion = true;
  node.metadata.version = 11;
  node.metadata.hasTimestamp = true;
  node.metadata.timestamp = "2020-01-02T03:04:05";
  node.metadata.hasChangeset = true;
  node.metadata.changeset = 101;
  node.metadata.hasUid = true;
  node.metadata.uid = 1001;
  node.metadata.hasUser = true;
  node.metadata.user = "node-user";
  store.insertNode(node);

  petrimaps::OsmWay way;
  way.id = 2;
  way.nodeRefs.push_back(1);
  way.tags["highway"] = "service";
  way.metadata.hasVersion = true;
  way.metadata.version = 12;
  way.metadata.hasTimestamp = true;
  way.metadata.timestamp = "2020-01-02T03:04:06";
  way.metadata.hasChangeset = true;
  way.metadata.changeset = 102;
  way.metadata.hasUid = true;
  way.metadata.uid = 1002;
  way.metadata.hasUser = true;
  way.metadata.user = "way-user";
  store.insertWay(way);

  petrimaps::OsmRelation relation;
  relation.id = 3;
  relation.members.push_back({"way", 2, ""});
  relation.tags["type"] = "route";
  relation.metadata.hasVersion = true;
  relation.metadata.version = 13;
  relation.metadata.hasTimestamp = true;
  relation.metadata.timestamp = "2020-01-02T03:04:07";
  relation.metadata.hasChangeset = true;
  relation.metadata.changeset = 103;
  relation.metadata.hasUid = true;
  relation.metadata.uid = 1003;
  relation.metadata.hasUser = true;
  relation.metadata.user = "relation-user";
  store.insertRelation(relation);

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "version=\"11\"",
                 "node metadata version is missing from XML");
  expectContains(xml, "timestamp=\"2020-01-02T03:04:05\"",
                 "node metadata timestamp is missing from XML");
  expectContains(xml, "changeset=\"101\"",
                 "node metadata changeset is missing from XML");
  expectContains(xml, "uid=\"1001\"",
                 "node metadata uid is missing from XML");
  expectContains(xml, "user=\"node-user\"",
                 "node metadata user is missing from XML");

  expectContains(xml, "version=\"12\"",
                 "way metadata version is missing from XML");
  expectContains(xml, "user=\"way-user\"",
                 "way metadata user is missing from XML");

  expectContains(xml, "version=\"13\"",
                 "relation metadata version is missing from XML");
  expectContains(xml, "user=\"relation-user\"",
                 "relation metadata user is missing from XML");
}

void testEscapesOsmXmlTagValues() {
  petrimaps::OsmPrimitiveStore store;
  store.insertNode({-1, 7.0, 47.0, {{"name", "A & B"}}, {}});

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expect(xml.find("A &amp; B") != std::string::npos,
         "XML writer did not escape an ampersand in a tag value");
}

void testWritesOsmXmlFile() {
  petrimaps::OsmPrimitiveStore store;
  store.insertNode({-1, 7.0, 47.0, {{"name", "File export test"}}, {}});

  const std::string fileName = "/tmp/petrimaps-test-export.osm";
  petrimaps::writeOsmXmlFile(store, fileName);

  std::ifstream input(fileName);
  const std::string xml((std::istreambuf_iterator<char>(input)),
                        std::istreambuf_iterator<char>());

  expect(input.good() || input.eof(), "could not read XML export file");
  expect(xml.find("File export test") != std::string::npos,
         "XML export file is missing node tag");
  expect(xml.find("</osm>") != std::string::npos,
         "XML export file is missing closing root tag");
}

void testWritesOsmXmlInPrimitiveBatches() {
  std::ostringstream out;
  petrimaps::OsmXmlStreamWriter writer(out);

  petrimaps::OsmPrimitiveStore firstBatch;
  firstBatch.insertNode({-1, 7.0, 47.0, {{"name", "First"}}, {}});
  writer.write(firstBatch);

  petrimaps::OsmPrimitiveStore secondBatch;
  secondBatch.insertWay({-1000000001, {-1}, {{"highway", "service"}}, {}});
  writer.write(secondBatch);
  writer.finish();

  const std::string xml = out.str();
  expect(xml.find("<node") != std::string::npos,
         "first XML batch is missing node");
  expect(xml.find("<way") != std::string::npos,
         "second XML batch is missing way");
  expect(xml.find("</osm>") != std::string::npos,
         "streamed XML is missing closing root tag");
}

void testWritesOsmRelationXml() {
  petrimaps::OsmPrimitiveStore store;
  store.insertWay({-1000000001, {-1, -2, -3, -1}, {}, {}});

  petrimaps::OsmRelation relation;
  relation.id = -2000000001;
  relation.members.push_back({"way", -1000000001, "outer"});
  relation.tags["type"] = "multipolygon";
  relation.tags["building"] = "yes";
  store.insertRelation(relation);

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "<relation", "missing relation element");
  expectContains(xml, "id=\"-2000000001\"", "missing relation ID");
  expectContains(xml, "<member", "missing relation member");
  expectContains(xml, "type=\"way\"", "missing relation member type");
  expectContains(xml,
                 "ref=\"-1000000001\"",
                 "missing relation member reference");
  expectContains(xml,
                 "role=\"outer\"",
                 "missing relation member role");
  expectContains(xml, "k=\"type\"", "missing multipolygon type key");
  expectContains(xml,
                 "v=\"multipolygon\"",
                 "missing multipolygon type value");
  expectContains(xml, "k=\"building\"", "missing relation building key");
  expectContains(xml,
                 "v=\"yes\"",
                 "missing relation building value");
}

void testStreamsTsvDirectlyToOsmXml() {
  std::ostringstream out;
  petrimaps::OsmTsvToXmlExporter exporter(out);

  const std::string chunk1 =
      "?osm_id\t?a\t?b\t?hasgeometry\n"
      "osmnode:16\tosmkey:amenity\t\"ferry_";
  const std::string chunk2 =
      "terminal\"\tPOINT(7 47)\n"
      "osmway:17\tosmkey:highway\t\"residential\"\t"
      "LINESTRING(7 47,8 48)\n";

  exporter.parse(chunk1.data(), chunk1.size());
  exporter.parse(chunk2.data(), chunk2.size());
  exporter.finish();
  expect(exporter.coordinateIndexSize() == 2,
         "coordinate index size does not reflect line coordinates");

  const std::string xml = out.str();
  expect(xml.find("<node") != std::string::npos,
         "streaming TSV export is missing node");
  expect(xml.find("<way") != std::string::npos,
         "streaming TSV export is missing way");
  expect(xml.find("v=\"ferry_terminal\"") != std::string::npos,
         "streaming TSV export did not normalize literal value");
  expect(xml.find("&quot;ferry_terminal&quot;") == std::string::npos,
         "streaming TSV export retained RDF literal quotes");
  expect(xml.find("</osm>") != std::string::npos,
         "streaming TSV export is missing closing root tag");
}

void testWritesSourceObjectGraphXml() {
  petrimaps::OsmPrimitiveStore store;
  // original OSM node
  store.insertNode({42, 7.0, 47.0, {{"name", "Source node"}}, {}});

  // way referencing node ID not geometry coordinates
  store.insertWay({99, {42, 42}, {{"highway", "service"}}, {}});

  petrimaps::OsmRelation relation;
  relation.id = 123;
  relation.members.push_back({"node", 42, "stop"});
  relation.members.push_back({"way", 99, ""});
  relation.tags["type"] = "route";
  store.insertRelation(relation);

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "id=\"42\"", "source node ID was not preserved");
  expectContains(xml, "id=\"99\"", "source way ID was not preserved");
  expectContains(xml, "ref=\"42\"", "way node reference was not preserved");
  expectContains(xml, "id=\"123\"", "source relation ID was not preserved");
  expectContains(xml, "role=\"stop\"", "relation member role was not preserved");
}

void testPreservesNestedRelationGraphSemanticsInXml() {
  petrimaps::OsmPrimitiveStore store;

  store.insertNode({10, 7.0, 47.0, {{"name", "Stop"}}, {}});
  store.insertNode({41, 7.1, 47.1, {}, {}});
  store.insertNode({42, 7.2, 47.2, {}, {}});

  store.insertWay({456, {41, 42}, {{"highway", "service"}}, {}});
  store.insertWay({789, {42, 41}, {{"highway", "service"}}, {}});
  
  petrimaps::OsmRelation child;
  child.id = 800;
  child.tags["type"] = "route";
  child.members.push_back({"way", 789, "forward"});
  expect(store.insertRelation(child), "child relation was not inserted");

  petrimaps::OsmRelation root;
  root.id = 123;
  root.tags["type"] = "multipolygon";
  root.tags["building"] = "yes";

  root.members.push_back({"way", 789, "inner"});
  root.members.push_back({"way", 456, "outer"});
  root.members.push_back({"node", 10, "label"});
  root.members.push_back({"relation", 800, ""});
  root.members.push_back({"way", 456, "forward"});
  expect(store.insertRelation(root), "root relation was not inserted");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "id=\"123\"", "root relation ID was not preserved");
  expectContains(xml, "id=\"800\"", "nested relation ID was not preserved");
  expectContains(xml, "k=\"type\" v=\"multipolygon\"",
                 "root relation type tag was not preserved");
  expectContains(xml, "k=\"building\" v=\"yes\"",
                 "root relation building tag was not preserved");

  const auto inner = xml.find(
    "ref=\"789\" role=\"inner\" type=\"way\"");
  const auto outer = xml.find(
    "ref=\"456\" role=\"outer\" type=\"way\"");
  const auto label = xml.find(
    "ref=\"10\" role=\"label\" type=\"node\"");
  const auto childMember = xml.find(
    "ref=\"800\" role=\"\" type=\"relation\"");
  const auto forward = xml.find(
    "ref=\"456\" role=\"forward\" type=\"way\"");

  expect(inner != std::string::npos, "inner member was not preserved");
  expect(outer != std::string::npos, "outer member was not preserved");
  expect(label != std::string::npos, "node member was not preserved");
  expect(childMember != std::string::npos,
         "nested relation member was not preserved");
  expect(forward != std::string::npos,
         "repeated way member with another role was not preserved");

  expect(inner < outer && outer < label && label < childMember &&
             childMember < forward,
         "relation member sequence changed during XML export");
}

void testDeduplicatesSourcePrimitivesById() {
  petrimaps::OsmPrimitiveStore store;

  const petrimaps::OsmNode node =
      {42, 7.0, 47.0, {{"name", "Source node"}}, {}};
  expect(store.insertNode(node), "first source node was not inserted");
  expect(!store.insertNode(node),
         "identical source node must not be inserted twice");
  expect(store.getNodes().size() == 1, "duplicate source node was stored");

  const petrimaps::OsmWay way =
      {99, {42, 42}, {{"highway", "service"}}, {}};
  expect(store.insertWay(way), "first source way was not inserted");
  expect(!store.insertWay(way),
         "identical source way must not be inserted twice");
  expect(store.getWays().size() == 1, "duplicate source way was stored");
  expect(store.getWays()[0].nodeRefs == std::vector<int64_t>({42, 42}),
         "source way node-reference order changed");

  petrimaps::OsmRelation relation;
  relation.id = 123;
  relation.members.push_back({"node", 42, "stop"});
  relation.members.push_back({"way", 99, ""});
  relation.tags["type"] = "route";

  expect(store.insertRelation(relation),
         "first source relation was not inserted");
  expect(!store.insertRelation(relation),
         "identical source relation must not be inserted twice");
  expect(store.getRelations().size() == 1, "duplicate source relation was stored");
  expect(store.getRelations()[0].members[0].role == "stop",
         "relation member role changed");
  expect(store.getRelations()[0].members[1].ref == 99,
         "relation member reference changed");

  expectRuntimeError(
      [&store]() { store.insertNode({42, 8.0, 47.0, {}, {}}); },
      "conflicting node definition was accepted");

  expectRuntimeError(
      [&store]() { store.insertWay({99, {42}, {{"highway", "service"}}, {}}); },
      "conflicting way definition was accepted");

  petrimaps::OsmRelation conflictingRelation = relation;
  conflictingRelation.members[0].role = "platform";
  expectRuntimeError(
      [&store, &conflictingRelation]() {
        store.insertRelation(conflictingRelation);
      },
      "conflicting relation definition was accepted");
}

void testPrimitiveIndexPreservesIdentityAndCopies() {
  petrimaps::OsmPrimitiveStore store;
  for (int64_t id = 1; id <= 512; ++id) {
    expect(store.insertNode({id, 7.0, 47.0, {}, {}}), "node insertion failed");
    expect(store.insertWay({id, {id}, {}, {}}), "way insertion failed");
    petrimaps::OsmRelation relation;
    relation.id = id;
    relation.members.push_back({"way", id, ""});
    expect(store.insertRelation(relation), "relation insertion failed");
  }
  auto copy = store;
  auto moved = std::move(copy);
  expect(!moved.insertNode({1, 7.0, 47.0, {}, {}}), "copied node index lost identity");
  expect(!moved.insertWay({1, {1}, {}, {}}), "copied way index lost identity");
  petrimaps::OsmRelation first;
  first.id = 1;
  first.members.push_back({"way", 1, ""});
  expect(!moved.insertRelation(first), "copied relation index lost identity");
  expectRuntimeError([&moved]() { moved.insertNode({1, 8.0, 47.0, {}, {}}); },
                     "copied index accepted conflicting node");
  expect(moved.insertNode({513, 7.0, 47.0, {}, {}}), "copied index rejected new node");
  expect(store.getNodes().size() == 512 && moved.getNodes().size() == 513,
         "copy did not preserve independent stores");
  expect(store.getNodes().front().id == 1 && store.getNodes().back().id == 512,
         "index changed insertion order");
}

void testFindsUnresolvedOsmReferences() {
  petrimaps::OsmPrimitiveStore store;

  store.insertNode({42, 7.0, 47.0, {}, {}});

  // Way 77 already exists, but one of its referenced nodes is absent.
  store.insertWay({77, {42, 43, 42}, {}, {}});

  petrimaps::OsmRelation relation;
  relation.id = 123;
  relation.members.push_back({"node", 10, "stop"});
  relation.members.push_back({"way", 77, ""});
  relation.members.push_back({"way", 99, "outer"});
  relation.members.push_back({"way", 99, "inner"});
  relation.members.push_back({"relation", 800, ""});
  store.insertRelation(relation);

  const auto unresolved =
      petrimaps::findUnresolvedOsmReferences(store);

  expect(unresolved.nodeIds.size() == 2,
         "unexpected unresolved node count");
  expect(unresolved.nodeIds.count(10) == 1,
         "relation node reference was not collected");
  expect(unresolved.nodeIds.count(43) == 1,
         "way node reference was not collected");

  expect(unresolved.wayIds.size() == 1,
         "repeated missing way was not deduplicated");
  expect(unresolved.wayIds.count(99) == 1,
         "missing relation way reference was not collected");

  expect(unresolved.relationIds.size() == 1,
         "unexpected unresolved relation count");
  expect(unresolved.relationIds.count(800) == 1,
         "nested relation reference was not collected");

  expect(!unresolved.empty(),
         "non-empty unresolved reference set reported as empty");
}

void expectOsmMetadataQuery(const std::string& query,
                            const std::string& subjectVariable,
                            const std::string& objectDescription) {
  expectContains(
      query,
      "PREFIX osmmeta: <https://www.openstreetmap.org/meta/>",
      objectDescription + " query has no osmmeta prefix");

  expectContains(
      query,
      "?version ?timestamp ?changeset ?uid ?user",
      objectDescription + " query does not select all metadata fields");

  for (const auto* field :
       {"version", "timestamp", "changeset", "uid", "user"}) {
    expectContains(
        query,
        std::string("OPTIONAL { ") + subjectVariable +
            " osmmeta:" + field + " ?" + field + " . }",
        objectDescription + " query does not request metadata " + field);
  }
}

void testBuildsGeometryProbeQuery() {
  const std::string query = R"(PREFIX geo: <http://www.opengis.net/ont/geosparql#>

SELECT ?a ?hasgeometry WHERE {
  ?a geo:hasGeometry/geo:asWKT ?hasgeometry .
}
LIMIT 100)";

  const auto probe = petrimaps::buildGeometryProbeQuery(query);

  expectContains(
      probe,
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#>",
      "geometry probe should preserve PREFIX");

  expectContains(
      probe,
      "SELECT ?a ?hasgeometry WHERE",
      "geometry probe should contain the original SELECT");

  expectContains(
      probe,
      "LIMIT 100",
      "geometry probe should preserve the original LIMIT");

  expectContains(
      probe,
      "LIMIT 1",
      "geometry probe should add an outer LIMIT 1");

  expect(
      probe.find("PREFIX geo:") < probe.find("SELECT * WHERE"),
      "PREFIX should appear before the outer SELECT");

  expect(
      probe.find("LIMIT 100") < probe.rfind("LIMIT 1"),
      "outer LIMIT 1 should appear after the original LIMIT");
}

void testBuildsGeometryExportQueryWithAlias() {
  const std::string query = R"(PREFIX geo: <http://www.opengis.net/ont/geosparql#>

SELECT ?a ?hasgeometry WHERE {
  ?a geo:hasGeometry/geo:asWKT ?hasgeometry .
})";

  const auto exportQuery =
      petrimaps::buildGeometryExportQuery(query, "?a");

  expectContains(
      exportQuery,
      "SELECT (?a AS ?osm_id) ?hasgeometry WHERE",
      "geometry export should alias the detected column to ?osm_id");

  expectContains(
      exportQuery,
      "SELECT ?a ?hasgeometry WHERE",
      "geometry export should preserve the original SELECT");

  expectContains(
      exportQuery,
      "?osm_id ?a ?b .",
      "geometry export should look up object tags");

  expectContains(
      exportQuery,
      "ORDER BY ?osm_id",
      "geometry export should order rows by object ID");

  expect(
      exportQuery.find("PREFIX geo:") <
          exportQuery.find("SELECT ?osm_id ?a ?b ?hasgeometry"),
      "PREFIX should appear before the export SELECT");
}

void testBuildsGeometryExportQueryWithOsmId() {
  const std::string query = R"(
SELECT ?osm_id ?hasgeometry WHERE {
  ?osm_id <http://example.org/geometry> ?hasgeometry .
})";

  const auto exportQuery =
      petrimaps::buildGeometryExportQuery(query, "?osm_id");

  expectContains(
      exportQuery,
      "SELECT ?osm_id ?hasgeometry WHERE",
      "geometry export should preserve the ?osm_id projection");

  expectNotContains(
      exportQuery,
      "(?osm_id AS ?osm_id)",
      "geometry export should not alias ?osm_id to itself");

  expectContains(
      exportQuery,
      "ORDER BY ?osm_id",
      "geometry export should order rows by object ID");
}

void testRejectsGeometryQueryWithoutSelect() {
  const std::string query =
      "ASK WHERE { ?subject ?predicate ?object }";

  expectInvalidArgument(
      [&]() {
        petrimaps::buildGeometryProbeQuery(query);
      },
      "geometry probe should reject a query without SELECT");

  expectInvalidArgument(
      [&]() {
        petrimaps::buildGeometryExportQuery(query, "?a");
      },
      "geometry export should reject a query without SELECT");
}

void testBuildsQleverWayBatchQuery() {
  const std::set<int64_t> wayIds = {7, 195725410};

  const auto query =
      petrimaps::buildQleverWayBatchQuery(wayIds);

  expectContains(query, "PREFIX osmway:",
                 "way query has no osmway prefix");

  expectOsmMetadataQuery(query, "?way", "way");

  expectContains(query,
                 "VALUES (?way ?way_id)",
                 "way query does not bind numeric IDs");

  expectContains(query,
                 "(<https://www.openstreetmap.org/way/7> 7)",
                 "way query is missing the first way ID");

  expectContains(query,
                 "(<https://www.openstreetmap.org/way/195725410> 195725410)",
                 "way query is missing the second way ID");

  expectContains(query,
                 "osmway:member_id ?node_ref",
                 "way query does not request node references");

  expectContains(query,
                 "osmway:member_pos ?node_sequence",
                 "way query does not request node order");

  expectContains(query,
                 "BIND(\"node\" AS ?record_kind)",
                 "way query does not emit node rows");

  expectContains(query,
                 "BIND(\"tag\" AS ?record_kind)",
                 "way query does not emit tag rows");

  expectContains(query,
       "ql:prefix-match(STR(?tag_key),",
       "way query must convert tag-key IRIs before QLever prefix matching");

  expectContains(query,
                "ORDER BY ?way_id\n",
                "way query must order only by numeric way ID");

  expectNotContains(query,
                "ORDER BY ?way_id ?record_kind",
                "way query must not force an unnecessary full sort");

  const std::string wayValues = "VALUES (?way ?way_id)";
  const auto wayUnion = query.find("  UNION\n");

  expect(wayUnion != std::string::npos &&
                query.find(wayValues) < wayUnion &&
                query.find(wayValues, wayUnion) != std::string::npos,
           "way query must bind IDs independently in both UNION branches");

  expectInvalidArgument(
      []() {
        petrimaps::buildQleverWayBatchQuery({});
      },
      "empty way batch was accepted");

  expectInvalidArgument(
      []() {
        petrimaps::buildQleverWayBatchQuery({0});
      },
      "non-positive source way ID was accepted");
}

void testBuildsQleverNodeBatchQuery() {
  const std::set<int64_t> nodeIds = {1, 7023125348};

  const auto query =
      petrimaps::buildQleverNodeBatchQuery(nodeIds);

  expectOsmMetadataQuery(query, "?node", "node");

  expectContains(query, "<http://www.openstreetmap.org/node/1>",
                 "node query has no HTTP node namespace");

  expectContains(query, "<https://www.openstreetmap.org/node/1>",
                 "node query has no HTTPS node namespace");

  expectContains(query,
                 "VALUES (?node ?node_id)",
                 "node query does not bind numeric IDs");

  expectContains(query,
                 "(<https://www.openstreetmap.org/node/1> 1)",
                 "node query is missing the first node ID");

  expectContains(query,
                 "(<https://www.openstreetmap.org/node/7023125348> 7023125348)",
                 "node query is missing an HTTPS node ID");

  expectContains(query,
                 "(<http://www.openstreetmap.org/node/1> 1)",
                 "node query is missing an HTTP node ID");

  expectContains(query,
                 "geo:hasGeometry / geo:asWKT ?wkt",
                 "node query does not request WKT coordinates");

  expectContains(query,
                 "BIND(\"coordinate\" AS ?record_kind)",
                 "node query does not emit coordinate rows");

  const std::string coordinateRecordKind =
      "BIND(\"coordinate\" AS ?record_kind)";
  const auto firstCoordinate = query.find(coordinateRecordKind);

  expect(firstCoordinate != std::string::npos &&
             query.find(coordinateRecordKind, firstCoordinate + 1) !=
                 std::string::npos,
         "node query must request coordinates from both node namespaces");

  expectContains(query,
                 "BIND(\"tag\" AS ?record_kind)",
                 "node query does not emit tag rows");

  expectContains(
    query,
    "ql:prefix-match(STR(?tag_key),",
    "way query must convert tag-key IRIs before QLever prefix matching");

  expectContains(query,
                 "ORDER BY ?node_id\n",
                 "node query must order only by numeric node ID");

  expectNotContains(query,
                 "ORDER BY ?node_id ?record_kind",
                 "node query must not force an unnecessary full sort");

  const std::string nodeValues = "VALUES (?node ?node_id)";
  const auto firstNodeUnion = query.find("  UNION\n");
  const auto secondNodeUnion =
      query.find("  UNION\n", firstNodeUnion + 1);

  expect(firstNodeUnion != std::string::npos &&
           secondNodeUnion != std::string::npos &&
           query.find(nodeValues) < firstNodeUnion &&
           query.find(nodeValues, firstNodeUnion + 1) !=
               std::string::npos &&
           query.find(nodeValues, secondNodeUnion + 1) !=
               std::string::npos,
       "node query must bind IDs independently in all three UNION branches");

  expectInvalidArgument(
      []() {
        petrimaps::buildQleverNodeBatchQuery({});
      },
      "empty node batch was accepted");

  expectInvalidArgument(
      []() {
        petrimaps::buildQleverNodeBatchQuery({-1});
      },
      "non-positive source node ID was accepted");
}

void testBuildsQleverRelationBatchQuery() {
  const std::set<int64_t> relationIds = {51477, 800};

  const auto query =
      petrimaps::buildQleverRelationBatchQuery(relationIds);

  expectOsmMetadataQuery(query, "?relation", "relation");

  expectContains(query, "PREFIX osmrel:",
                 "relation query has no osmrel prefix");

  expectContains(query,
                 "VALUES (?relation ?relation_id)",
                 "relation query does not bind numeric IDs");

  expectContains(query,
                 "(<https://www.openstreetmap.org/relation/800> 800)",
                 "relation query is missing relation 800");

  expectContains(query,
                 "(<https://www.openstreetmap.org/relation/51477> 51477)",
                 "relation query is missing relation 51477");

  expectContains(query,
                 "?relation osmrel:member ?member",
                 "relation query does not request members");

  expectContains(query,
                 "osmrel:member_id ?member_ref",
                 "relation query does not request member references");

  expectContains(query,
                 "osmrel:member_pos ?member_sequence",
                 "relation query does not request member ordering");

  expectContains(query,
                 "osmrel:member_role ?member_role",
                 "relation query does not request member roles");

  expectContains(query,
                 "?member_ref rdf:type ?member_type",
                 "relation query does not request member types");

  expectContains(query,
                 "BIND(\"member\" AS ?record_kind)",
                 "relation query does not emit member rows");

  expectContains(query,
                 "BIND(\"tag\" AS ?record_kind)",
                 "relation query does not emit tag rows");

  expectContains(
    query,
    "ql:prefix-match(STR(?tag_key),",
    "way query must convert tag-key IRIs before QLever prefix matching");

  expectContains(query,
                 "ORDER BY ?relation_id\n",
                 "relation query must order only by numeric relation ID");

  expectNotContains(query,
                 "ORDER BY ?relation_id ?record_kind",
                 "relation query must not force an unnecessary full sort");

  const std::string relationValues =
        "VALUES (?relation ?relation_id)";
  const auto relationUnion = query.find("  UNION\n");

  expect(relationUnion != std::string::npos &&
           query.find(relationValues) < relationUnion &&
           query.find(relationValues, relationUnion) !=
               std::string::npos,
       "relation query must bind IDs independently in both UNION branches");
  expectInvalidArgument(
      []() {
        petrimaps::buildQleverRelationBatchQuery({});
      },
      "empty relation batch was accepted");

  expectInvalidArgument(
      []() {
        petrimaps::buildQleverRelationBatchQuery({-1});
      },
      "non-positive source relation ID was accepted");
}

void testBuildsOhmBatchQueries() {
  const auto wayQuery = petrimaps::buildQleverWayBatchQuery(
      {201854840}, petrimaps::OsmSourceDataset::Ohm);
  const auto nodeQuery = petrimaps::buildQleverNodeBatchQuery(
      {100117363, 26038657}, petrimaps::OsmSourceDataset::Ohm);
  const auto relationQuery = petrimaps::buildQleverRelationBatchQuery(
      {2890863}, petrimaps::OsmSourceDataset::Ohm);

  expectContains(wayQuery,
                 "<https://www.openhistoricalmap.org/way/201854840>",
                 "OHM way query does not use the OHM source IRI");
  expectContains(nodeQuery,
                 "<https://www.openhistoricalmap.org/node/100117363>",
                 "OHM node query does not use the OHM source IRI");
  expectContains(relationQuery,
                 "<https://www.openhistoricalmap.org/relation/2890863>",
                 "OHM relation query does not use the OHM source IRI");

  expectNotContains(wayQuery,
                    "<https://www.openstreetmap.org/way/201854840>",
                    "OHM way query unexpectedly targets an OSM object");
  expectNotContains(nodeQuery,
                    "<https://www.openstreetmap.org/node/100117363>",
                    "OHM node query unexpectedly targets an OSM object");
  expectNotContains(relationQuery,
                    "<https://www.openstreetmap.org/relation/2890863>",
                    "OHM relation query unexpectedly targets an OSM object");

  expectContains(relationQuery,
                 "PREFIX osmrel: <https://www.openstreetmap.org/relation/>",
                 "OHM relation query must retain the shared member vocabulary");
  expectContains(relationQuery,
                 "PREFIX osmkey: <https://www.openstreetmap.org/wiki/Key:>",
                 "OHM relation query must retain the shared tag vocabulary");
  expectContains(nodeQuery,
                 "<http://www.openhistoricalmap.org/node/26038657>",
                 "OHM node query does not support historical HTTP node IRIs");
}

void testReadsOsmMetadataFromTsv() {
  const auto expectCompleteMetadata =
      [](const petrimaps::OsmMetadata& metadata,
         const std::string& objectDescription) {
        expect(metadata.hasVersion && metadata.version == 118,
               objectDescription + " version metadata was not preserved");
        expect(metadata.hasTimestamp &&
                   metadata.timestamp == "2026-09-20T18:09:18Z",
               objectDescription + " timestamp metadata was not preserved");
        expect(metadata.hasChangeset && metadata.changeset == 189310666,
               objectDescription + " changeset metadata was not preserved");
        expect(metadata.hasUid && metadata.uid == 1494719,
               objectDescription + " uid metadata was not preserved");
        expect(metadata.hasUser && metadata.user == "wolfbert",
               objectDescription + " user metadata was not preserved");
      };

  std::vector<petrimaps::OsmNode> nodes;
  petrimaps::OsmNodeResultReader nodeReader(
      [&nodes](const petrimaps::OsmNode& node) {
        nodes.push_back(node);
      });

  const std::string nodeTsv =
      "node_id\trecord_kind\ttag_key\ttag_value\twkt\t"
      "version\ttimestamp\tchangeset\tuid\tuser\n"
      "7023125348\tcoordinate\t\t\tPOINT(7.1 47.1)\t"
      "118\t2026-09-20T18:09:18\t189310666\t1494719\twolfbert\n";

  nodeReader.parse(nodeTsv.data(), nodeTsv.size());
  nodeReader.finish();

  expect(nodes.size() == 1, "expected one metadata node");
  expectCompleteMetadata(nodes[0].metadata, "node");

  std::vector<petrimaps::OsmWay> ways;
  petrimaps::OsmWayResultReader wayReader(
      [&ways](const petrimaps::OsmWay& way) {
        ways.push_back(way);
      });

  const std::string wayTsv =
      "way_id\trecord_kind\ttag_key\ttag_value\t"
      "node_ref\tnode_sequence\t"
      "version\ttimestamp\tchangeset\tuid\tuser\n"
      "195725410\tnode\t\t\t7023125348\t0\t"
      "118\t2026-09-20T18:09:18\t189310666\t1494719\twolfbert\n";

  wayReader.parse(wayTsv.data(), wayTsv.size());
  wayReader.finish();

  expect(ways.size() == 1, "expected one metadata way");
  expectCompleteMetadata(ways[0].metadata, "way");

  std::vector<petrimaps::OsmRelation> relations;
  petrimaps::OsmRelationResultReader relationReader(
      [&relations](const petrimaps::OsmRelation& relation) {
        relations.push_back(relation);
      });

  const std::string relationTsv =
      "relation_id\trecord_kind\ttag_key\ttag_value\t"
      "member_type\tmember_ref\tmember_role\tmember_sequence\t"
      "version\ttimestamp\tchangeset\tuid\tuser\n"
      "51477\tmember\t\t\tway\t195725410\touter\t0\t"
      "118\t2026-09-20T18:09:18\t"
      "<https://www.openhistoricalmap.org/changeset/189310666>\t"
      "1494719\twolfbert\n";

  relationReader.parse(relationTsv.data(), relationTsv.size());
  relationReader.finish();

  expect(relations.size() == 1, "expected one metadata relation");
  expectCompleteMetadata(relations[0].metadata, "relation");
}

void testRejectsConflictingOsmMetadataFromTsv() {
  expectRuntimeError(
      []() {
        petrimaps::OsmNodeResultReader reader(
            [](const petrimaps::OsmNode&) {});

        const std::string tsv =
            "node_id\trecord_kind\ttag_key\ttag_value\twkt\t"
            "version\ttimestamp\tchangeset\tuid\tuser\n"
            "1\tcoordinate\t\t\tPOINT(7.1 47.1)\t1\t\t\t\t\n"
            "1\ttag\tname\tConflicting node\t\t2\t\t\t\t\n";

        reader.parse(tsv.data(), tsv.size());
      },
      "node reader accepted conflicting version metadata");
}

void testReadsOsmIrisInRelationTsv() {
  std::vector<petrimaps::OsmRelation> relations;
  petrimaps::OsmRelationResultReader reader(
      [&relations](const petrimaps::OsmRelation& relation) {
        relations.push_back(relation);
      });

  const std::string tsv =
      "relation_id\trecord_kind\ttag_key\ttag_value\t"
      "member_type\tmember_ref\tmember_role\tmember_sequence\n"
      "<https://www.openstreetmap.org/relation/51477>\t\"member\"\t\t\t"
      "<https://www.openstreetmap.org/way>\t"
      "https://www.openstreetmap.org/way/195725410\t\"outer\"\t0\n"
      "<https://www.openstreetmap.org/relation/51477>\tmember\t\t\t"
      "http://www.openstreetmap.org/node\t"
      "http://www.openstreetmap.org/node/7023125348\tlabel\t1\n"
      "<https://www.openhistoricalmap.org/relation/99999>\tmember\t\t\t"
      "https://www.openstreetmap.org/relation\t"
      "https://www.openhistoricalmap.org/relation/1000\tinner\t0\n";

  reader.parse(tsv.data(), tsv.size());
  reader.finish();

  expect(relations.size() == 2, "expected two parsed relations");
  expect(relations[0].id == 51477, "IRI relation ID was not parsed");
  expect(relations[0].members.size() == 2, "expected two members");
  expect(relations[0].members[0].ref == 195725410,
         "IRI way member ID was not parsed");
  expect(relations[0].members[1].ref == 7023125348,
         "IRI node member ID was not parsed");
  expect(relations[0].members[0].role == "outer",
         "literal member role was not normalized");
  expect(relations[0].members[1].role == "label",
         "literal member role was not normalized");
  expect(relations[1].id == 99999, "OHM IRI relation ID was not parsed");
  expect(relations[1].members.size() == 1,
         "expected one OHM relation member");
  expect(relations[1].members[0].ref == 1000,
         "OHM IRI relation member ID was not parsed");
  expect(relations[1].members[0].role == "inner",
         "OHM relation member role was not normalized");
}

void testReadsRelationMembersFromTsv() {
  std::vector<petrimaps::OsmRelation> relations;
  petrimaps::OsmRelationResultReader reader(
       [&relations](const petrimaps::OsmRelation& relation) {
         relations.push_back(relation);
       });

  const auto tsv =
      readFixture("src/qlever-petrimaps/tests/fixtures/relation-mixed-members.tsv");

  // Deliberately split the fixture in the middle: network callbacks are not
  // guaranteed to end at TSV row boundaries.
  const auto split = tsv.size() / 2;
  reader.parse(tsv.data(), split);
  reader.parse(tsv.data() + split, tsv.size() - split);
  reader.finish();

  expect(relations.size() == 1, "expected one parsed relation");

  const auto& relation = relations[0];
  expect(relation.id == 123, "relation ID was not preserved");
  expect(relation.tags.at("type") == "multipolygon",
         "relation type tag was not preserved");
  expect(relation.tags.at("building") == "yes",
         "relation building tag was not preserved");

  expect(relation.members.size() == 4,
         "expected four relation members");

  // Input order was outer, inner, node, relation.
  // Output must follow member_sequence: inner, outer, node, relation.
  expect(relation.members[0].type == "way" &&
             relation.members[0].ref == 789 &&
             relation.members[0].role == "inner",
         "first member was not ordered by sequence");

  expect(relation.members[1].type == "way" &&
             relation.members[1].ref == 456 &&
             relation.members[1].role == "outer",
         "second member was not ordered by sequence");

  expect(relation.members[2].type == "node" &&
             relation.members[2].ref == 10 &&
             relation.members[2].role == "label",
         "node member was not preserved");

  expect(relation.members[3].type == "relation" &&
             relation.members[3].ref == 800 &&
             relation.members[3].role.empty(),
         "nested relation member was not preserved");

}

void testCollectsRelationTsvIntoPrimitiveStore() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmRelationTsvCollector collector(&store);

  const auto tsv =
      readFixture("src/qlever-petrimaps/tests/fixtures/relation-mixed-members.tsv");

  const auto split = tsv.size() / 2;
  collector.parse(tsv.data(), split);
  collector.parse(tsv.data() + split, tsv.size() - split);
  collector.finish();

  expect(store.getNodes().empty(),
         "relation fixture must not invent referenced nodes");
  expect(store.getWays().empty(),
         "relation fixture must not invent referenced ways");
  expect(store.getRelations().size() == 1,
         "parsed relation did not enter the primitive store");

  const auto& relation = store.getRelations()[0];
  expect(relation.id == 123, "stored relation ID changed");
  expect(relation.tags.at("type") == "multipolygon",
         "stored relation tags changed");
  expect(relation.members.size() == 4,
         "stored relation members changed");
  expect(relation.members[0].ref == 789 &&
             relation.members[0].role == "inner",
         "stored member ordering changed");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const auto xml = out.str();

  expectContains(xml, "<relation", "stored relation was not serialized");
  expectContains(xml, "id=\"123\"", "serialized relation ID changed");
  expectContains(xml, "k=\"type\" v=\"multipolygon\"",
                "serialized relation type tag changed");
  expectContains(xml, "k=\"building\" v=\"yes\"",
                "serialized relation building tag changed");

  const auto inner = xml.find(
      "ref=\"789\" role=\"inner\" type=\"way\"");
  const auto outer = xml.find(
      "ref=\"456\" role=\"outer\" type=\"way\"");
  const auto label = xml.find(
      "ref=\"10\" role=\"label\" type=\"node\"");
  const auto nested = xml.find(
      "ref=\"800\" role=\"\" type=\"relation\"");

  expect(inner != std::string::npos,
         "inner way member was not serialized");
  expect(outer != std::string::npos,
         "outer way member was not serialized");
  expect(label != std::string::npos,
         "label node member was not serialized");
  expect(nested != std::string::npos,
         "nested relation member was not serialized");

  expect(inner < outer && outer < label && label < nested,
         "member_sequence order changed between relation TSV and XML");
}

void testPreservesTurnRestrictionSemanticsFromTsvToXml() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmRelationTsvCollector collector(&store);

  const auto tsv =
      readFixture("src/qlever-petrimaps/tests/fixtures/relation-turn-restriction.tsv");

  const auto split = tsv.size() / 2;
  collector.parse(tsv.data(), split);
  collector.parse(tsv.data() + split, tsv.size() - split);
  collector.finish();

  expect(store.getRelations().size() == 1,
         "turn-restriction relation was not collected");

  const auto& relation = store.getRelations()[0];
  expect(relation.id == 900, "turn-restriction ID changed");
  expect(relation.tags.at("type") == "restriction",
         "turn-restriction type tag changed");
  expect(relation.tags.at("restriction") == "no_left_turn",
         "turn-restriction value changed");

  expect(relation.members.size() == 3,
         "turn-restriction member count changed");

  expect(relation.members[0].type == "way" &&
             relation.members[0].ref == 100 &&
             relation.members[0].role == "from",
         "from member changed");

  expect(relation.members[1].type == "node" &&
             relation.members[1].ref == 200 &&
             relation.members[1].role == "via",
         "via member changed");

  expect(relation.members[2].type == "way" &&
             relation.members[2].ref == 300 &&
             relation.members[2].role == "to",
         "to member changed");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "k=\"type\" v=\"restriction\"",
                 "restriction type was not serialized");
  expectContains(xml, "k=\"restriction\" v=\"no_left_turn\"",
                 "restriction value was not serialized");

  const auto from = xml.find(
      "ref=\"100\" role=\"from\" type=\"way\"");
  const auto via = xml.find(
      "ref=\"200\" role=\"via\" type=\"node\"");
  const auto to = xml.find(
      "ref=\"300\" role=\"to\" type=\"way\"");

  expect(from != std::string::npos, "from member was not serialized");
  expect(via != std::string::npos, "via member was not serialized");
  expect(to != std::string::npos, "to member was not serialized");
  expect(from < via && via < to,
         "turn-restriction member sequence changed in XML");    
}

void testRejectsInvalidRelationTsv() {
  const std::string header =
      "relation_id\trecord_kind\ttag_key\ttag_value\t"
      "member_type\tmember_ref\tmember_role\tmember_sequence\n";

  expectRuntimeError(
      []() {
        petrimaps::OsmRelationResultReader reader(
           [](const petrimaps::OsmRelation&) {});
        const std::string missingSequenceHeader =
            "relation_id\trecord_kind\ttag_key\ttag_value\t"
            "member_type\tmember_ref\tmember_role\n";
        reader.parse(missingSequenceHeader.data(),
                     missingSequenceHeader.size());
      },
      "relation reader accepted a TSV header without member_sequence");

  expectRuntimeError(
      [&header]() {
         petrimaps::OsmRelationResultReader reader(
             [](const petrimaps::OsmRelation&) {});
         const std::string tsv =
             header +
             "123\tmember\t\t\tarea\t42\t\t0\n";
         reader.parse(tsv.data(), tsv.size());
      },
      "relation reader accepted an unsupported member type");

  expectRuntimeError(
      [&header]() {
        petrimaps::OsmRelationResultReader reader(
           [](const petrimaps::OsmRelation&) {});
        const std::string tsv =
            header +
            "123\tmember\t\t\tway\t10\touter\t0\n"
            "123\tmember\t\t\tway\t11\tinner\t0\n";
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "relation reader accepted duplicate member_sequence values.");

  expectRuntimeError(
      [&header]() {
        petrimaps::OsmRelationResultReader reader(
            [](const petrimaps::OsmRelation&) {});
        const std::string tsv =
            header +
            "2\ttag\tname\tSecond\t\t\t\t\n"
            "1\ttag\tname\tFirst\t\t\t\t\n";
        reader.parse(tsv.data(), tsv.size());
      },
      "relation reader accepted unordered relation IDs");

  expectRuntimeError(
      [&header]() {
        petrimaps::OsmRelationResultReader reader(
            [](const petrimaps::OsmRelation&) {});
        const std::string tsv =
            header +
            "123\tmember\t\t\tway\t10\touter\t-1\n";
        reader.parse(tsv.data(), tsv.size());
      },
      "relation reader accepted a negative member_sequence");
}

void testCollectsWayTsvIntoPrimitiveStore() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmWayTsvCollector collector(&store);

  const auto tsv =
      readFixture("src/qlever-petrimaps/tests/fixtures/way-ordered-node-refs.tsv");

  const auto split = tsv.size() / 2;
  collector.parse(tsv.data(), split);
  collector.parse(tsv.data() + split, tsv.size() - split);
  collector.finish();

  expect(store.getNodes().empty(),
         "way fixture must not invent referenced nodes");
  expect(store.getRelations().empty(),
         "way fixture must not invent relations");
  expect(store.getWays().size() == 1,
         "parsed way did not enter the primitive store");

  const auto& way = store.getWays()[0];
  expect(way.id == 99, "stored way ID changed");
  expect(way.tags.at("highway") == "service",
         "stored way highway tag changed");
  expect(way.tags.at("name") == "Example way",
         "stored way name tag changed");

  expect(way.nodeRefs.size() == 3,
         "stored way node-reference count changed");
  expect(way.nodeRefs[0] == 41,
         "first node reference was not ordered by sequence");
  expect(way.nodeRefs[1] == 42,
         "second node reference was not ordered by sequence");
  expect(way.nodeRefs[2] == 42,
         "repeated node reference was not preserved");
}

void testJoinsSplitQleverTagValues() {
  const std::string relationHeader =
      "relation_id\trecord_kind\ttag_key\ttag_value\t"
      "member_type\tmember_ref\tmember_role\tmember_sequence\n";
  petrimaps::OsmRelation relation;
  petrimaps::OsmRelationResultReader relationReader(
      [&relation](const petrimaps::OsmRelation& value) {
        relation = value;
      });
  const std::string relationTsv =
      relationHeader +
      "123\ttag\tref\tKH-194\t\t\t\t\n"
      "123\ttag\tref\tKFH-1938-560\t\t\t\t\n"
      "123\ttag\tref\tKH-194\t\t\t\t\n";
  relationReader.parse(relationTsv.data(), relationTsv.size());
  relationReader.finish();

  expect(relation.tags.at("ref") == "KFH-1938-560;KH-194",
         "relation reader did not join and deduplicate split ref values");

  const std::string wayHeader =
      "way_id\trecord_kind\ttag_key\ttag_value\t"
      "node_ref\tnode_sequence\n";
  petrimaps::OsmWay way;
  petrimaps::OsmWayResultReader wayReader(
      [&way](const petrimaps::OsmWay& value) { way = value; });
  const std::string wayTsv =
      wayHeader +
      "99\ttag\tref\tKH-194\t\t\n"
      "99\ttag\tref\tKFH-1938-560\t\t\n";
  wayReader.parse(wayTsv.data(), wayTsv.size());
  wayReader.finish();

  expect(way.tags.at("ref") == "KFH-1938-560;KH-194",
         "way reader did not join split ref values");

  const std::string nodeHeader =
      "node_id\trecord_kind\ttag_key\ttag_value\twkt\n";
  petrimaps::OsmNode node;
  petrimaps::OsmNodeResultReader nodeReader(
      [&node](const petrimaps::OsmNode& value) { node = value; });
  const std::string nodeTsv =
      nodeHeader +
      "https://www.openstreetmap.org/node/9701442006\t"
      "coordinate\t\t\tPOINT(9.0 51.0)\n"
      "https://www.openstreetmap.org/node/9701442006\t"
      "tag\thttps://www.openstreetmap.org/wiki/Key:ref\tKH-194\t\n"
      "https://www.openstreetmap.org/node/9701442006\t"
      "tag\thttps://www.openstreetmap.org/wiki/Key:ref\t"
      "KFH-1938-560\t\n";
  nodeReader.parse(nodeTsv.data(), nodeTsv.size());
  nodeReader.finish();

  expect(node.tags.at("ref") == "KFH-1938-560;KH-194",
         "node reader did not join split ref values");
}

void testCollectsNodeTsvIntoPrimitiveStore() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmNodeTsvCollector collector(&store);

  const auto tsv =
      readFixture("src/qlever-petrimaps/tests/fixtures/node-source-primitives.tsv");

  const auto split = tsv.size() / 2;
  collector.parse(tsv.data(), split);
  collector.parse(tsv.data() + split, tsv.size() - split);
  collector.finish();

  expect(store.getWays().empty(),
         "node fixture must not invent ways");
  expect(store.getRelations().empty(),
         "node fixture must not invent relations");
  expect(store.getNodes().size() == 2,
         "parsed nodes did not enter the primitive store");

  const auto& first = store.getNodes()[0];
  expect(first.id == 41, "first source node ID changed");
  expect(first.lon == 7.1 && first.lat == 47.1,
         "first source node coordinates changed");
  expect(first.tags.at("name") == "North gate",
         "first source node tag changed");

  const auto& second = store.getNodes()[1];
  expect(second.id == 42, "second source node ID changed");
  expect(second.lon == 7.2 && second.lat == 47.2,
         "second source node coordinates changed");
  expect(second.tags.at("amenity") == "bench",
         "second source node tag changed");
}

void testCollectsQleverWktNodeTsvIntoPrimitiveStore() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmNodeTsvCollector collector(&store);

  const std::string tsv =
      "node_id\trecord_kind\ttag_key\ttag_value\twkt\n"
      "http://www.openstreetmap.org/node/7023125348\t"
      "coordinate\t\t\tPOINT(13.061613 48.267994)\n"
      "http://www.openstreetmap.org/node/7023125348\t"
      "tag\thttps://www.openstreetmap.org/wiki/Key:name\t"
      "\"QLever test node\"@en\t\n";

  collector.parse(tsv.data(), tsv.size());
  collector.finish();

  expect(store.getNodes().size() == 1,
         "QLever WKT TSV did not produce one node");

  const auto& node = store.getNodes()[0];

  expect(node.id == 7023125348,
         "QLever node IRI was not converted to its numeric ID");

  expect(node.lon == 13.061613,
         "QLever WKT longitude was not preserved");

  expect(node.lat == 48.267994,
         "QLever WKT latitude was not preserved");

  expect(node.tags.at("name") == "QLever test node",
         "QLever tag predicate or literal was not normalized");
}

void testCollectsHttpsQleverWktNodeTsvIntoPrimitiveStore() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmNodeTsvCollector collector(&store);

  const std::string tsv =
      "node_id\trecord_kind\ttag_key\ttag_value\twkt\n"
      "https://www.openstreetmap.org/node/7023125348\t"
      "coordinate\t\t\tPOINT(13.061613 48.267994)\n"
      "https://www.openstreetmap.org/node/7023125348\t"
      "tag\thttps://www.openstreetmap.org/wiki/Key:name\t"
      "\"QLever test node\"@en\t\n";

  collector.parse(tsv.data(), tsv.size());
  collector.finish();

  expect(store.getNodes().size() == 1,
         "HTTPS QLever WKT TSV did not produce one node");
  expect(store.getNodes()[0].id == 7023125348,
         "HTTPS node IRI was not converted to its numeric ID");
  expect(store.getNodes()[0].tags.at("name") == "QLever test node",
         "HTTPS node tag predicate or literal was not normalized");
}

void testConvertsMultiPolygonToMultipolygonRelation() {
  petrimaps::OsmObject multiPolygon;
  multiPolygon.id = "osmway:20";
  multiPolygon.tags["landuse"] = "residential";
  multiPolygon.wkt =
      "MULTIPOLYGON("
      "((0 0,2 0,2 2,0 0)),"
      "((3 0,6 0,6 3,3 0),(4 1,5 1,4 2,4 1))"
      ")";

  const auto store =
      petrimaps::osmPrimitivesFromOsmObjects({multiPolygon});

  expect(store.getNodes().size() == 9,
         "multipolygon should create nine distinct geometry nodes");
  expect(store.getWays().size() == 3,
         "multipolygon should create two outer ways and one inner way");
  expect(store.getRelations().size() == 1,
         "multipolygon should create one relation");

  const auto& firstOuterWay = store.getWays()[0];
  const auto& secondOuterWay = store.getWays()[1];
  const auto& innerWay = store.getWays()[2];
  const auto& relation = store.getRelations()[0];

  expect(firstOuterWay.tags.empty(),
         "multipolygon member ways must not receive feature tags");
  expect(secondOuterWay.tags.empty(),
         "multipolygon member ways must not receive feature tags");
  expect(innerWay.tags.empty(),
         "multipolygon inner ways must not receive feature tags");

  expect(firstOuterWay.nodeRefs.front() == firstOuterWay.nodeRefs.back(),
         "first outer way must be closed");
  expect(secondOuterWay.nodeRefs.front() == secondOuterWay.nodeRefs.back(),
         "second outer way must be closed");
  expect(innerWay.nodeRefs.front() == innerWay.nodeRefs.back(),
         "inner way must be closed");

  expect(relation.id == -2000000001,
         "unexpected multipolygon relation ID");
  expect(relation.members.size() == 3,
         "multipolygon relation should have three members");

  expect(relation.members[0].ref == firstOuterWay.id,
         "first relation member must reference first outer way");
  expect(relation.members[0].role == "outer",
         "first relation member must have outer role");

  expect(relation.members[1].ref == secondOuterWay.id,
         "second relation member must reference second outer way");
  expect(relation.members[1].role == "outer",
         "second relation member must have outer role");

  expect(relation.members[2].ref == innerWay.id,
         "third relation member must reference inner way");
  expect(relation.members[2].role == "inner",
         "third relation member must have inner role");

  expect(relation.tags.at("type") == "multipolygon",
         "relation must have type=multipolygon");
  expect(relation.tags.at("landuse") == "residential",
         "relation must preserve original tags");
}

void testConvertsMultiPointToRelation() {
  petrimaps::OsmObject multiPoint;
  multiPoint.id = "osmnode:21";
  multiPoint.tags["name"] = "Survey markers";
  multiPoint.wkt = "MULTIPOINT(7 47,8 48,9 49)";

  const auto store =
      petrimaps::osmPrimitivesFromOsmObjects({multiPoint});

  expect(store.getNodes().size() == 3,
         "multipoint should create three geometry nodes");
  expect(store.getWays().empty(),
         "multipoint should not create ways");
  expect(store.getRelations().size() == 1,
         "multipoint should create one relation");

  const auto& relation = store.getRelations()[0];

  expect(store.getNodes()[0].id == -1, "unexpected first multipoint node ID");
  expect(store.getNodes()[1].id == -2, "unexpected second multipoint node ID");
  expect(store.getNodes()[2].id == -3, "unexpected third multipoint node ID");

  expect(store.getNodes()[0].tags.empty(),
         "multipoint geometry node must be untagged");
  expect(store.getNodes()[1].tags.empty(),
         "multipoint geometry node must be untagged");
  expect(store.getNodes()[2].tags.empty(),
         "multipoint geometry node must be untagged");

  expect(relation.id == -2000000001,
         "unexpected multipoint relation ID");
  expect(relation.members.size() == 3,
         "multipoint relation should have three members");

  expect(relation.members[0].type == "node",
         "first multipoint member must be a node");
  expect(relation.members[0].ref == -1,
         "first multipoint member must reference first node");
  expect(relation.members[0].role.empty(),
         "multipoint node member must have an empty role");

  expect(relation.members[2].type == "node",
         "third multipoint member must be a node");
  expect(relation.members[2].ref == -3,
         "third multipoint member must reference third node");

  expect(relation.tags.at("type") == "multipoint",
         "relation must have type=multipoint");
  expect(relation.tags.at("name") == "Survey markers",
         "relation must keep original multipoint tags");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "<relation", "missing multipoint relation XML");
  expectContains(xml, "type=\"node\"", "missing node member XML type");
  expectContains(xml, "role=\"\"", "missing empty member role XML");
  expectContains(xml, "v=\"multipoint\"",
                 "missing type=multipoint XML tag");
}

void testConvertsMultiLineStringToRelation() {
  petrimaps::OsmObject multiLine;
  multiLine.id = "osmway:22";
  multiLine.tags["highway"] = "service";
  multiLine.wkt =
      "MULTILINESTRING((7 47,8 48),(9 50,10 51))";

  const auto store =
      petrimaps::osmPrimitivesFromOsmObjects({multiLine});

  expect(store.getNodes().size() == 4,
         "multilinestring should create four geometry nodes");
  expect(store.getWays().size() == 2,
         "multilinestring should create two geometry ways");
  expect(store.getRelations().size() == 1,
         "multilinestring should create one relation");

  const auto& firstWay = store.getWays()[0];
  const auto& secondWay = store.getWays()[1];
  const auto& relation = store.getRelations()[0];

  expect(firstWay.id == -1000000001,
         "unexpected first multiline way ID");
  expect(secondWay.id == -1000000002,
         "unexpected second multiline way ID");

  expect(firstWay.tags.empty(),
         "first multiline geometry way must be untagged");
  expect(secondWay.tags.empty(),
         "second multiline geometry way must be untagged");

  expect(firstWay.nodeRefs.size() == 2,
         "first multiline way must reference two nodes");
  expect(secondWay.nodeRefs.size() == 2,
         "second multiline way must reference two nodes");

  expect(relation.id == -2000000001,
         "unexpected multiline relation ID");
  expect(relation.members.size() == 2,
         "multilinestring relation should have two members");

  expect(relation.members[0].type == "way",
         "first multiline member must be a way");
  expect(relation.members[0].ref == firstWay.id,
         "first multiline member must reference first way");
  expect(relation.members[0].role.empty(),
         "multiline way member must have an empty role");

  expect(relation.members[1].type == "way",
         "second multiline member must be a way");
  expect(relation.members[1].ref == secondWay.id,
         "second multiline member must reference second way");

  expect(relation.tags.at("type") == "multilinestring",
         "relation must have type=multilinestring");
  expect(relation.tags.at("highway") == "service",
         "relation must keep original multiline tags");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "<relation", "missing multiline relation XML");
  expectContains(xml, "type=\"way\"", "missing way member XML type");
  expectContains(xml, "role=\"\"", "missing empty way-member role XML");
  expectContains(xml, "v=\"multilinestring\"",
                 "missing type=multilinestring XML tag");
}

void testQleverResolverSkipsCompleteStore() {
  petrimaps::OsmPrimitiveStore store;
  store.insertNode({42, 13.0, 48.0, {}, {}});

  // No references exist, so backendUrl must never be used.
  petrimaps::resolveQleverOsmReferencesIntoStore(
      "unused-backend-url", &store);

  expect(store.getNodes().size() == 1,
         "resolver changed an already complete store");

  expectInvalidArgument(
      []() {
        petrimaps::resolveQleverOsmReferencesIntoStore(
            "unused-backend-url", nullptr);
      },
      "resolver accepted a null primitive store");
}

void testQleverResolverSkipsCompleteRelationCycle() {
  petrimaps::OsmPrimitiveStore store;

  petrimaps::OsmRelation first;
  first.id = 1001;
  first.tags["type"] = "route";
  first.members.push_back({"relation", 1002, "forward"});
  expect(store.insertRelation(first), "first cycle relation was not inserted");

  petrimaps::OsmRelation second;
  second.id = 1002;
  second.tags["type"] = "route";
  second.members.push_back({"relation", 1001, "backward"});
  expect(store.insertRelation(second),
         "second cycle relation was not inserted");

  const auto unresolved = petrimaps::findUnresolvedOsmReferences(store);
  expect(unresolved.empty(),
         "complete relation cycle was incorrectly marked unresolved");

  petrimaps::resolveQleverOsmReferencesIntoStore(
      "unused-backend-url", &store);

  expect(store.getRelations().size() == 2,
         "resolver changed a complete relation cycle");
  expect(store.getRelations()[0].members[0].ref == 1002 &&
             store.getRelations()[0].members[0].role == "forward",
         "first cycle edge changed");
  expect(store.getRelations()[1].members[0].ref == 1001 &&
             store.getRelations()[1].members[0].role == "backward",
         "second cycle edge changed");
}

void testQleverResolverHonorsLimitsBeforeNetworkRequest() {
  petrimaps::OsmPrimitiveStore store;
  store.insertWay({77, {42}, {}, {}});

  petrimaps::OsmQleverResolutionLimits noRounds;
  noRounds.maxRounds = 0;
  noRounds.maxObjects = 100;

  try {
    petrimaps::resolveQleverOsmReferencesIntoStore(
        "unused-backend-url", &store, "", noRounds);
    throw std::runtime_error(
        "resolver accepted unresolved references with maxRounds=0");
  } catch (const std::runtime_error& error) {
    expectContains(error.what(), "maxRounds=0",
                   "round-limit diagnostic is missing its limit");
    expectContains(error.what(), "nodes=1 [42]",
                   "round-limit diagnostic is missing node ID 42");
  }

  petrimaps::OsmQleverResolutionLimits oneObject;
  oneObject.maxRounds = 1;
  oneObject.maxObjects = 1;

  try {
    petrimaps::resolveQleverOsmReferencesIntoStore(
        "unused-backend-url", &store, "", oneObject);
    throw std::runtime_error(
        "resolver accepted unresolved references at maxObjects");
  } catch (const std::runtime_error& error) {
    expectContains(error.what(), "maxObjects=1",
                   "object-limit diagnostic is missing its limit");
    expectContains(error.what(), "nodes=1 [42]",
                   "object-limit diagnostic is missing node ID 42");
  }
}

void testQleverResolverHonorsRelationDepthBeforeNetworkRequest() {
  petrimaps::OsmPrimitiveStore store;

  petrimaps::OsmRelation root;
  root.id = 1;
  root.members.push_back({"relation", 2, ""});
  store.insertRelation(root);

  petrimaps::OsmQleverResolutionLimits limits;
  limits.maxRounds = 1;
  limits.maxObjects = 100;
  limits.maxRelationDepth = 0;

  try {
    petrimaps::resolveQleverOsmReferencesIntoStore(
        "unused-backend-url", &store, "", limits);

    throw std::runtime_error(
        "resolver accepted a child relation beyond maxRelationDepth");
  } catch (const std::runtime_error& error) {
    expectContains(error.what(), "maxRelationDepth=0",
                   "depth-limit diagnostic is missing its limit");

    expectContains(error.what(), "relation ID 2",
                   "depth-limit diagnostic is missing relation ID 2");

    expectContains(error.what(), "depth 1",
                   "depth-limit diagnostic is missing child depth");
  }
}

void testConvertsGeometryCollectionToRelation() {
  petrimaps::OsmObject collection;
  collection.id = "osmrel:23";
  collection.tags["name"] = "Mixed feature";
  collection.wkt =
      "GEOMETRYCOLLECTION("
      "POINT(7 47),"
      "LINESTRING(7 47,8 48),"
      "POLYGON((9 47,10 47,10 48,9 47))"
      ")";

  const auto store =
      petrimaps::osmPrimitivesFromOsmObjects({collection});

  expect(store.getNodes().size() == 5,
         "collection should reuse the shared point/line node and create "
         "three polygon nodes");
  expect(store.getWays().size() == 2,
         "collection should create one line way and one polygon way");
  expect(store.getRelations().size() == 1,
         "collection should create one parent relation");

  const auto& relation = store.getRelations()[0];

  expect(store.getNodes()[0].tags.empty(),
         "collection point node must be untagged");
  expect(store.getWays()[0].tags.empty(),
         "collection line way must be untagged");
  expect(store.getWays()[1].tags.empty(),
         "collection polygon way must be untagged");

  expect(relation.id == -2000000001,
         "unexpected collection relation ID");
  expect(relation.members.size() == 3,
         "collection relation should have three members");

  expect(relation.members[0].type == "node",
         "first collection member must be a node");
  expect(relation.members[0].ref == -1,
         "first collection member must reference point node");

  expect(relation.members[1].type == "way",
         "second collection member must be a way");
  expect(relation.members[1].ref == store.getWays()[0].id,
         "second collection member must reference line way");

  expect(relation.members[2].type == "way",
         "third collection member must be a way");
  expect(relation.members[2].ref == store.getWays()[1].id,
         "third collection member must reference polygon way");

  expect(relation.tags.at("type") == "geometrycollection",
         "relation must have type=geometrycollection");
  expect(relation.tags.at("name") == "Mixed feature",
         "collection relation must retain original tags");

  std::ostringstream out;
  petrimaps::writeOsmXml(store, out);
  const std::string xml = out.str();

  expectContains(xml, "<relation", "missing collection relation XML");
  expectContains(xml, "type=\"node\"", "missing node member XML type");
  expectContains(xml, "type=\"way\"", "missing way member XML type");
  expectContains(xml, "v=\"geometrycollection\"",
                 "missing type=geometrycollection XML tag");
}

void testParsesTypedSourcePrimitiveRoots() {
  const std::string tsv =
      "primitive_type\tprimitive_id\n"
      "node\t42\n"
      "way\t99\n"
      "relation\t123\n"
      "node\t42\n";

  const auto roots = petrimaps::parseSourcePrimitiveRootsFromTsv(
      tsv, petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);

  expect(roots.nodeIds == std::set<int64_t>{42},
         "node root was not parsed");
  expect(roots.wayIds == std::set<int64_t>{99},
         "way root was not parsed");
  expect(roots.relationIds == std::set<int64_t>{123},
         "relation root was not parsed");
}

void testParsesLegacyRelationRootsAsSourcePrimitiveRoots() {
  const std::string tsv =
      "?relation_id\n"
      "51477\n"
      "800\n"
      "51477\n";

  const auto roots = petrimaps::parseSourcePrimitiveRootsFromTsv(
      tsv, petrimaps::OsmSourceRootQueryFormat::LegacyRelationIds);

  expect(roots.nodeIds.empty(),
         "legacy relation roots must not create node roots");
  expect(roots.wayIds.empty(),
         "legacy relation roots must not create way roots");
  expect(roots.relationIds == std::set<int64_t>{800, 51477},
         "legacy relation roots were not parsed and deduplicated");
}

void testRejectsInvalidSourcePrimitiveRoots() {
  expectRuntimeError(
      []() {
        petrimaps::parseSourcePrimitiveRootsFromTsv(
            "primitive_type\tprimitive_id\n"
            "area\t42\n",
            petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);
      },
      "unsupported primitive type was accepted");

  expectRuntimeError(
      []() {
        petrimaps::parseSourcePrimitiveRootsFromTsv(
            "primitive_type\tprimitive_id\n"
            "node\t0\n",
            petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);
      },
      "zero primitive ID was accepted");

  expectRuntimeError(
      []() {
        petrimaps::parseSourcePrimitiveRootsFromTsv(
            "primitive_type\tprimitive_id\n"
            "way\t-1\n",
            petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);
      },
      "negative primitive ID was accepted");

  expectRuntimeError(
      []() {
        petrimaps::parseSourcePrimitiveRootsFromTsv(
            "primitive_type\tother_column\n"
            "node\t42\n",
            petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);
      },
      "missing primitive_id column was accepted");

  expectRuntimeError(
      []() {
        petrimaps::parseSourcePrimitiveRootsFromTsv(
            "primitive_type\tprimitive_id\n",
            petrimaps::OsmSourceRootQueryFormat::TypedPrimitives);
      },
      "empty root result was accepted");
}

void testReadsFixedOsmObjectRowsInChunks() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      "?record_kind\t?osm_type\t?osm_id\t?sequence\t"
      "?tag_key\t?tag_value\t?node_ref\t?member_type\t?member_ref\t"
      "?member_role\t?lon\t?lat\t?version\t?timestamp\t"
      "?changeset\t?uid\t?user\n"
      "object\tnode\t10\t\t\t\t\t\t\t\t\"7.8\"\t\"47.9\"\t"
      "3\t2026-01-01T00:00:00Z\t12\t8\talice\n"
      "tag\tnode\t10\t\tname\tCafé\t\t\t\t\t\t\t\t\t\t\t\n";

  const auto split = tsv.size() / 2;
  reader.parse(tsv.data(), split);
  reader.parse(tsv.data() + split, tsv.size() - split);
  reader.finish();

  expect(store.getNodes().size() == 1,
         "fixed TSV must produce one node");
  expect(store.getNodes()[0].id == 10,
         "fixed TSV changed the source node ID");
  expect(store.getNodes()[0].lon == 7.8 && store.getNodes()[0].lat == 47.9,
         "fixed TSV changed node coordinates");
  expect(store.getNodes()[0].tags.at("name") == "Café",
         "fixed TSV changed node tags");
  expect(store.getNodes()[0].metadata.hasVersion &&
             store.getNodes()[0].metadata.version == 3,
         "fixed TSV lost node metadata");
}

void testRejectsForeignFieldsInFixedOsmObjectRow() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      "record_kind\tosm_type\tosm_id\tsequence\t"
      "tag_key\ttag_value\tnode_ref\tmember_type\tmember_ref\t"
      "member_role\tlon\tlat\tversion\ttimestamp\t"
      "changeset\tuid\tuser\n"
      "object\tnode\t10\t\tname\tCafé\t\t\t\t\t"
      "7.8\t47.9\t\t\t\t\t\n";

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "object row accepted tag fields");
}

void testRejectsForeignFieldsInFixedOsmTagRow() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      "record_kind\tosm_type\tosm_id\tsequence\t"
      "tag_key\ttag_value\tnode_ref\tmember_type\tmember_ref\t"
      "member_role\tlon\tlat\tversion\ttimestamp\t"
      "changeset\tuid\tuser\n"
      "object\tnode\t10\t\t\t\t\t\t\t\t"
      "7.8\t47.9\t\t\t\t\t\n"
      "tag\tnode\t10\t\tname\tCafé\t\t\t\t\t"
      "\t\t3\t\t\t\t\n";

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "tag row accepted metadata fields");
}

void testReadsFixedOsmWayNodeRowsInOrder() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      "record_kind\tosm_type\tosm_id\tsequence\t"
      "tag_key\ttag_value\tnode_ref\tmember_type\tmember_ref\t"
      "member_role\tlon\tlat\tversion\ttimestamp\t"
      "changeset\tuid\tuser\n"
      "object\tnode\t10\t\t\t\t\t\t\t\t7.8\t47.9\t\t\t\t\t\n"
      "object\tnode\t11\t\t\t\t\t\t\t\t7.9\t47.9\t\t\t\t\t\n"
      "object\tway\t20\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
      "tag\tway\t20\t\thighway\tresidential\t\t\t\t\t"
      "\t\t\t\t\t\t\n"
      "way-node\tway\t20\t0\t\t\t10\t\t\t\t"
      "\t\t\t\t\t\t\n"
      "way-node\tway\t20\t1\t\t\t11\t\t\t\t"
      "\t\t\t\t\t\t\n";

  const auto split = tsv.size() / 2;
  reader.parse(tsv.data(), split);
  reader.parse(tsv.data() + split, tsv.size() - split);
  reader.finish();

  expect(store.getWays().size() == 1,
         "fixed TSV must produce one way");
  expect(store.getWays()[0].id == 20,
         "fixed TSV changed the source way ID");
  expect(store.getWays()[0].tags.at("highway") == "residential",
         "fixed TSV changed the source way tag");
  expect(store.getWays()[0].nodeRefs ==
             std::vector<int64_t>({10, 11}),
         "fixed TSV changed way-node order");
}

void testRejectsNonContiguousFixedOsmWayNodeSequence() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      "record_kind\tosm_type\tosm_id\tsequence\t"
      "tag_key\ttag_value\tnode_ref\tmember_type\tmember_ref\t"
      "member_role\tlon\tlat\tversion\ttimestamp\t"
      "changeset\tuid\tuser\n"
      "object\tway\t20\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
      "way-node\tway\t20\t1\t\t\t10\t\t\t\t"
      "\t\t\t\t\t\t\n";

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "fixed TSV accepted a non-zero first way-node sequence");
}

void testReadsFixedOsmRelationMembersInOrder() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "way", "20", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "relation", "30", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "tag", "relation", "30", "", "type", "multipolygon", "",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "30", "0", "", "", "",
          "way", "20", "outer", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "30", "1", "", "", "",
          "relation", "31", "subarea", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "relation", "31", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""});

  const auto split = tsv.size() / 2;
  reader.parse(tsv.data(), split);
  reader.parse(tsv.data() + split, tsv.size() - split);
  reader.finish();

  expect(store.getRelations().size() == 2,
         "fixed TSV must produce one relation");
  expect(store.getRelations()[0].id == 30,
         "fixed TSV changed the source relation ID");
  expect(store.getRelations()[0].tags.at("type") == "multipolygon",
         "fixed TSV changed relation tags");
  expect(store.getRelations()[0].members.size() == 2,
         "fixed TSV lost relation members");

  expect(store.getRelations()[0].members[0].type == "way" &&
             store.getRelations()[0].members[0].ref == 20 &&
             store.getRelations()[0].members[0].role == "outer",
         "fixed TSV changed the first relation member");

  expect(store.getRelations()[0].members[1].type == "relation" &&
             store.getRelations()[0].members[1].ref == 31 &&
             store.getRelations()[0].members[1].role == "subarea",
         "fixed TSV changed the nested relation member");
}

void testRejectsNonContiguousFixedRelationMemberSequence() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "relation", "30", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "30", "1", "", "", "",
          "way", "20", "outer", "", "", "", "", "", "", ""});

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "fixed TSV accepted a non-zero first relation-member sequence");
}

void testAcceptsClosedFixedOsmSourceObjectGraph() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "node", "10", "", "", "", "", "",
          "", "", "7.8", "47.9", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "node", "11", "", "", "", "", "",
          "", "", "7.9", "47.9", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "way", "20", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "0", "", "", "10",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "1", "", "", "11",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "relation", "30", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "30", "0", "", "", "",
          "way", "20", "outer", "", "", "", "", "", "", ""});

  reader.parse(tsv.data(), tsv.size());
  reader.finish();

  expect(store.getNodes().size() == 2,
         "closed fixed TSV lost source nodes");
  expect(store.getWays().size() == 1,
         "closed fixed TSV lost source ways");
  expect(store.getRelations().size() == 1,
         "closed fixed TSV lost source relations");
}

void testRejectsUnclosedFixedOsmSourceObjectGraph() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "way", "20", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "0", "", "", "10",
          "", "", "", "", "", "", "", "", "", ""});

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "fixed TSV accepted a way whose node was absent");
}

void testWritesClosedFixedOsmTsvToPbf() {
  const std::string fileName =
      "/tmp/qlever-petrimaps-fixed-tsv-test.osm.pbf";
  const std::string xmlFileName =
      "/tmp/qlever-petrimaps-fixed-tsv-test.osm";

  std::remove(fileName.c_str());
  std::remove(xmlFileName.c_str());

  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "node", "10", "", "", "", "", "",
          "", "", "7.8", "47.9",
          "3", "2020-01-02T03:04:05Z", "101", "1001", "test-user"}) +
      fixedOsmTsvRow({
          "object", "node", "11", "", "", "", "", "",
          "", "", "7.9", "47.9", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "way", "20", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "tag", "way", "20", "", "highway", "residential",
          "", "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "0", "", "", "10",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "1", "", "", "11",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "way-node", "way", "20", "2", "", "", "10",
          "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "relation", "30", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "tag", "relation", "30", "", "type", "multipolygon",
          "", "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "30", "0", "", "", "",
          "way", "20", "outer", "", "", "", "", "", "", ""}) +
          fixedOsmTsvRow({
          "object", "relation", "40", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "tag", "relation", "40", "", "type", "route",
          "", "", "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "40", "0", "", "", "",
          "relation", "30", "child", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "40", "1", "", "", "",
          "way", "20", "forward", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "relation-member", "relation", "40", "2", "", "", "",
          "way", "20", "backward", "", "", "", "", "", "", ""});

  reader.parse(tsv.data(), tsv.size());
  reader.finish();

  expect(petrimaps::findUnresolvedOsmReferences(store).empty(),
         "fixed TSV contains unresolved references");

  petrimaps::writeOsmXmlFile(store, xmlFileName);
  petrimaps::writeOsmPbfFile(store, fileName);

  struct PbfCollector : osmium::handler::Handler {
    std::set<int64_t> allNodeIds;
    std::set<int64_t> allWayIds;
    std::set<int64_t> allRelationIds;

    std::vector<int64_t> allWayNodeRefs;
    std::vector<std::pair<osmium::item_type, int64_t>>
        allRelationMemberRefs;

    std::vector<int64_t> nodeIds;
    std::vector<double> nodeLons;
    std::vector<double> nodeLats;


    uint64_t node10Version = 0;
    std::string node10Timestamp;
    uint64_t node10Changeset = 0;
    uint64_t node10Uid = 0;
    std::string node10User;

    int64_t wayId = 0;
    std::vector<int64_t> wayNodeRefs;
    std::string highway;

    bool foundRelation = false;
    std::vector<osmium::item_type> relationMemberTypes;
    std::vector<int64_t> relationMemberRefs;
    std::vector<std::string> relationMemberRoles;
    std::string relationType;

    std::vector<int64_t> relationIds;
    std::vector<osmium::item_type> rootMemberTypes;
    std::vector<int64_t> rootMemberRefs;
    std::vector<std::string> rootMemberRoles;
    std::string rootRelationType;

    void node(const osmium::Node& value) {
      expect(value.id() > 0,
             "output contains a non-positive node Id");
      expect(allNodeIds.insert(value.id()).second,
             "output contains a duplicate node ID");

      nodeIds.push_back(value.id());
      nodeLons.push_back(value.location().lon());
      nodeLats.push_back(value.location().lat());

      if (value.id() == 10) {
       node10Version = value.version();
       node10Timestamp = value.timestamp().to_iso();
       node10Changeset = value.changeset();
       node10Uid = value.uid();
       node10User = value.user();
      }
    }

    void way(const osmium::Way& value) {

      expect(value.id() > 0,
             "output contains a non-positive way ID");
      expect(allWayIds.insert(value.id()).second,
             "output contains a duplicate way ID");

      wayId = value.id();

      for (const auto& nodeRef : value.nodes()) {
         allWayNodeRefs.push_back(nodeRef.ref());
         wayNodeRefs.push_back(nodeRef.ref());
      }

      for (const auto& tag : value.tags()) {
        if (std::string(tag.key()) == "highway") {
          highway = tag.value();
        }
      }
    }

    void relation(const osmium::Relation& value) {
      expect(value.id() > 0,
             "output contains a non-positive relation ID");
      expect(allRelationIds.insert(value.id()).second,
             "output contains a duplicate relation ID");

      relationIds.push_back(value.id());

      for (const auto& member : value.members()) {
        allRelationMemberRefs.push_back(
            {member.type(), member.ref()});
      }

      if (value.id() == 30) {
        foundRelation = true;
        
        for (const auto& member : value.members()) {
               relationMemberTypes.push_back(member.type());
               relationMemberRefs.push_back(member.ref());
               relationMemberRoles.push_back(member.role());
        }
        
        for (const auto& tag : value.tags()) {
          if (std::string(tag.key()) == "type") {
            relationType = tag.value();
          }
        }
      }

      if (value.id() == 40) {
       for (const auto& member : value.members()) {
         rootMemberTypes.push_back(member.type());
         rootMemberRefs.push_back(member.ref());
         rootMemberRoles.push_back(member.role());
       }

       for (const auto& tag : value.tags()) {
         if (std::string(tag.key()) == "type") {
              rootRelationType = tag.value();
         }
       }
      }
    }
  };

  const auto expectClosedOutput = [](const PbfCollector& output) {
    for (const auto nodeRef : output.allWayNodeRefs) {
      expect(output.allNodeIds.count(nodeRef) == 1,
             "output way references a missing node: " +
                 std::to_string(nodeRef));
    }

    for (const auto& member : output.allRelationMemberRefs) {
      const osmium::item_type type = member.first;
      const int64_t ref = member.second;

      if (type == osmium::item_type::node) {
        expect(output.allNodeIds.count(ref) == 1,
               "output relation references a missing node: " +
                   std::to_string(ref));
      } else if (type == osmium::item_type::way) {
        expect(output.allWayIds.count(ref) == 1,
               "output relation references a missing way: " +
                   std::to_string(ref));
      } else if (type == osmium::item_type::relation) {
        expect(output.allRelationIds.count(ref) == 1,
               "output relation references a missing relation: " +
                   std::to_string(ref));
      } else {
        throw std::runtime_error(
            "output relation contains an unexpected member type");
      }
    }
  };

  PbfCollector collector;
  osmium::io::Reader pbfReader(fileName);

  while (osmium::memory::Buffer buffer = pbfReader.read()) {
    osmium::apply(buffer, collector);
  }

  pbfReader.close();

  PbfCollector xmlCollector;
  osmium::io::Reader xmlReader(xmlFileName);

  while (osmium::memory::Buffer buffer = xmlReader.read()) {
       osmium::apply(buffer, xmlCollector);
  }

  xmlReader.close();

  expectClosedOutput(xmlCollector);
  expectClosedOutput(collector);

  expect(xmlCollector.nodeIds == collector.nodeIds,
         "XML and PBF have different node IDs");

  expect(xmlCollector.nodeLons.size() == collector.nodeLons.size(),
         "XML and PBF have different numbers of node longitudes");

  expect(xmlCollector.nodeLats.size() == collector.nodeLats.size(),
         "XML and PBF have different numbers of node latitudes");

  const double coordinateTolerance = 0.0000001;

  for (size_t i = 0; i < collector.nodeLons.size(); ++i) {
    expect(std::abs(xmlCollector.nodeLons[i] - collector.nodeLons[i]) <=
               coordinateTolerance,
           "XML and PBF have different node longitudes");

    expect(std::abs(xmlCollector.nodeLats[i] - collector.nodeLats[i]) <=
               coordinateTolerance,
           "XML and PBF have different node latitudes");
  }

  expect(xmlCollector.node10Version == collector.node10Version,
         "XML and PBF have different node 10 versions");

  expect(xmlCollector.node10Timestamp == collector.node10Timestamp,
         "XML and PBF have different node 10 timestamps");

  expect(xmlCollector.node10Changeset == collector.node10Changeset,
         "XML and PBF have different node 10 changesets");

  expect(xmlCollector.node10Uid == collector.node10Uid,
         "XML and PBF have different node 10 user IDs");

  expect(xmlCollector.node10User == collector.node10User,
         "XML and PBF have different node 10 users");

  expect(xmlCollector.wayId == collector.wayId,
         "XML and PBF have different way IDs");

  expect(xmlCollector.wayNodeRefs == collector.wayNodeRefs,
         "XML and PBF have different way-node order");

  expect(xmlCollector.highway == collector.highway,
         "XML and PBF have different highway tags");

  expect(xmlCollector.foundRelation == collector.foundRelation,
         "XML and PBF differ on relation 30");

  expect(xmlCollector.relationMemberTypes ==
             collector.relationMemberTypes,
         "XML and PBF have different relation member types");

  expect(xmlCollector.relationMemberRefs ==
             collector.relationMemberRefs,
         "XML and PBF have different relation member IDs");

  expect(xmlCollector.relationMemberRoles ==
             collector.relationMemberRoles,
         "XML and PBF have different relation member roles");

  expect(xmlCollector.relationType == collector.relationType,
         "XML and PBF have different relation type tags");

  expect(xmlCollector.relationIds == collector.relationIds,
         "XML and PBF have different relation IDs");

  expect(xmlCollector.rootMemberTypes == collector.rootMemberTypes,
         "XML and PBF have different root member types");

  expect(xmlCollector.rootMemberRefs == collector.rootMemberRefs,
         "XML and PBF have different root member IDs");

  expect(xmlCollector.rootMemberRoles == collector.rootMemberRoles,
         "XML and PBF have different root member roles");

  expect(xmlCollector.rootRelationType == collector.rootRelationType,
         "XML and PBF have different root relation tags");


  expect(collector.nodeIds == std::vector<int64_t>({10, 11}),
       "PBF changed source node IDs");

    expect(collector.nodeLons.size() == 2 &&
             collector.nodeLats.size() == 2,
         "PBF did not contain coordinates for both nodes");

  expect(std::abs(collector.nodeLons[0] - 7.8) <= coordinateTolerance &&
             std::abs(collector.nodeLats[0] - 47.9) <= coordinateTolerance,
         "PBF changed node 10 coordinates");

  expect(std::abs(collector.nodeLons[1] - 7.9) <= coordinateTolerance &&
             std::abs(collector.nodeLats[1] - 47.9) <= coordinateTolerance,
         "PBF changed node 11 coordinates");

  expect(collector.node10Version == 3,
         "PBF changed node 10 version");

  expect(collector.node10Timestamp == "2020-01-02T03:04:05Z",
         "PBF changed node 10 timestamp");

  expect(collector.node10Changeset == 101,
         "PBF changed node 10 changeset");

  expect(collector.node10Uid == 1001,
         "PBF changed node 10 user ID");

  expect(collector.node10User == "test-user",
         "PBF changed node 10 user");

  expect(collector.wayId == 20,
         "PBF changed source way ID");

  expect(collector.wayNodeRefs ==
             std::vector<int64_t>({10, 11, 10}),
         "PBF changed way-node order or repeated node refs");

  expect(collector.highway == "residential",
         "PBF lost the source way tag");

  expect(collector.foundRelation,
         "PBF lost source relation 30");

  expect(collector.relationMemberTypes ==
             std::vector<osmium::item_type>({
                 osmium::item_type::way}),
         "PBF changed relation member type");

  expect(collector.relationMemberRefs ==
             std::vector<int64_t>({20}),
         "PBF changed relation member reference");

  expect(collector.relationMemberRoles ==
             std::vector<std::string>({"outer"}),
         "PBF changed relation member role");

  expect(collector.relationType == "multipolygon",
         "PBF lost source relation tag");

  expect(collector.relationIds == std::vector<int64_t>({30, 40}),
         "PBF changed relation IDs or added an unexpected relation");

  expect(collector.rootMemberTypes ==
             std::vector<osmium::item_type>({
                 osmium::item_type::relation,
                 osmium::item_type::way,
                 osmium::item_type::way}),
         "PBF changed root relation member types or order");

  expect(collector.rootMemberRefs ==
             std::vector<int64_t>({30, 20, 20}),
         "PBF changed root relation member IDs or repeated references");

  expect(collector.rootMemberRoles ==
             std::vector<std::string>({"child", "forward", "backward"}),
         "PBF changed root relation member roles or order");

  expect(collector.rootRelationType == "route",
         "PBF lost the root relation type tag");

  std::remove(fileName.c_str());
  std::remove(xmlFileName.c_str());
}

void testFixedTsvXmlPbfAdditionalCases() {
  const std::string header = fixedOsmTsvRow({
      "record_kind", "osm_type", "osm_id", "sequence", "tag_key",
      "tag_value", "node_ref", "member_type", "member_ref", "member_role",
      "lon", "lat", "version", "timestamp", "changeset", "uid", "user"});
  const std::string tsv = header +
      fixedOsmTsvRow({"object","node","10","","","","","","","","-7.1234567","47.1234567","","","","",""}) +
      fixedOsmTsvRow({"tag","node","10","","name","한글 & <test> \"quote\"","","","","","","","","","","",""}) +
      fixedOsmTsvRow({"object","node","11","","","","","","","","7.9","47.9","","","","",""}) +
      fixedOsmTsvRow({"object","way","20","","","","","","","","","","2","2020-01-02T03:04:05Z","101","1001","way-user"}) +
      fixedOsmTsvRow({"tag","way","20","","highway","residential","","","","","","","","","","",""}) +
      fixedOsmTsvRow({"way-node","way","20","0","","","10","","","","","","","","","",""}) +
      fixedOsmTsvRow({"way-node","way","20","1","","","11","","","","","","","","","",""}) +
      fixedOsmTsvRow({"object","way","21","","","","","","","","","","","","","",""}) +
      fixedOsmTsvRow({"way-node","way","21","0","","","11","","","","","","","","","",""}) +
      fixedOsmTsvRow({"way-node","way","21","1","","","10","","","","","","","","","",""}) +
      fixedOsmTsvRow({"object","relation","30","","","","","","","","","","4","2020-01-02T03:04:06Z","102","1002","relation-user"}) +
      fixedOsmTsvRow({"tag","relation","30","","type","route","","","","","","","","","","",""}) +
      fixedOsmTsvRow({"relation-member","relation","30","0","","","","node","10","stop","","","","","","",""}) +
      fixedOsmTsvRow({"relation-member","relation","30","1","","","","way","20","forward","","","","","","",""}) +
      fixedOsmTsvRow({"relation-member","relation","30","2","","","","way","21","backward","","","","","","",""});
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);
  reader.parse(tsv.data(), tsv.size());
  reader.finish();
  expect(petrimaps::findUnresolvedOsmReferences(store).empty(), "fixture must be closed");

  const std::string xml = "/tmp/qlever-petrimaps-extra-test.osm";
  const std::string pbf = "/tmp/qlever-petrimaps-extra-test.osm.pbf";
  petrimaps::writeOsmXmlFile(store, xml);
  petrimaps::writeOsmPbfFile(store, pbf);

  struct Collector : osmium::handler::Handler {
    using Tags = std::map<std::string, std::string>;
    std::map<int64_t, Tags> nodeTags, wayTags, relationTags;
    std::map<int64_t, std::vector<int64_t>> ways;
    std::vector<osmium::item_type> types;
    std::vector<int64_t> refs;
    std::vector<std::string> roles;
    std::string name, wayUser, relationUser, wayTime, relationTime;
    uint64_t wayVersion = 0, wayChangeset = 0, wayUid = 0;
    uint64_t relationVersion = 0, relationChangeset = 0, relationUid = 0;
    uint64_t absentVersion = 1, absentChangeset = 1, absentUid = 1;
    std::string absentUser;
    double lon = 0, lat = 0;
    void node(const osmium::Node& n) {
      auto& tags = nodeTags[n.id()];
      for (const auto& tag : n.tags())
        expect(tags.emplace(tag.key(), tag.value()).second, "duplicate node tag");
      if (n.id() == 10) {
        lon = n.location().lon(); lat = n.location().lat();
        for (const auto& tag : n.tags()) if (std::string(tag.key()) == "name") name = tag.value();
        absentVersion = n.version(); absentChangeset = n.changeset(); absentUid = n.uid(); absentUser = n.user();
      }
    }
    void way(const osmium::Way& w) {
      auto& tags = wayTags[w.id()];
      for (const auto& tag : w.tags())
        expect(tags.emplace(tag.key(), tag.value()).second, "duplicate way tag");
      auto& nodes = ways[w.id()];
      for (const auto& n : w.nodes()) nodes.push_back(n.ref());
      if (w.id() == 20) { wayVersion = w.version(); wayTime = w.timestamp().to_iso(); wayChangeset = w.changeset(); wayUid = w.uid(); wayUser = w.user(); }
    }
    void relation(const osmium::Relation& r) {
      auto& tags = relationTags[r.id()];
      for (const auto& tag : r.tags())
        expect(tags.emplace(tag.key(), tag.value()).second, "duplicate relation tag");
      relationVersion = r.version(); relationTime = r.timestamp().to_iso(); relationChangeset = r.changeset(); relationUid = r.uid(); relationUser = r.user();
      for (const auto& m : r.members()) { types.push_back(m.type()); refs.push_back(m.ref()); roles.push_back(m.role()); }
    }
  };
  Collector x, p;
  auto read = [](const std::string& path, Collector& out) {
    osmium::io::Reader input(path);
    while (osmium::memory::Buffer buffer = input.read()) osmium::apply(buffer, out);
    input.close();
  };
  read(xml, x); read(pbf, p);
  const std::map<int64_t, std::vector<int64_t>> expectedWays = {{20, {10, 11}}, {21, {11, 10}}};
  const std::map<int64_t, Collector::Tags> expectedNodeTags = {
      {10, {{"name", "한글 & <test> \"quote\""}}}, {11, {}}};
  const std::map<int64_t, Collector::Tags> expectedWayTags = {{20, {{"highway", "residential"}}}, {21, {}}};
  const std::map<int64_t, Collector::Tags> expectedRelationTags = {{30, {{"type", "route"}}}};
  expect(x.nodeTags == p.nodeTags && x.wayTags == p.wayTags &&
             x.relationTags == p.relationTags, "XML and PBF tags differ");
  for (const auto* c : {&x, &p}) {
    expect(c->nodeTags == expectedNodeTags && c->wayTags == expectedWayTags &&
               c->relationTags == expectedRelationTags, "object tags changed");
    expect(c->ways == expectedWays, "way IDs or node order changed");
    expect(c->types == std::vector<osmium::item_type>({osmium::item_type::node, osmium::item_type::way, osmium::item_type::way}) && c->refs == std::vector<int64_t>({10,20,21}) && c->roles == std::vector<std::string>({"stop","forward","backward"}), "relation members changed");
    expect(c->name == "한글 & <test> \"quote\"", "Unicode or escaped tag changed");
    expect(std::abs(c->lon - (-7.1234567)) < 0.0000001 && std::abs(c->lat - 47.1234567) < 0.0000001, "precise coordinates changed");
    expect(c->wayVersion == 2 && c->wayTime == "2020-01-02T03:04:05Z" && c->wayChangeset == 101 && c->wayUid == 1001 && c->wayUser == "way-user", "way metadata changed");
    expect(c->relationVersion == 4 && c->relationTime == "2020-01-02T03:04:06Z" && c->relationChangeset == 102 && c->relationUid == 1002 && c->relationUser == "relation-user", "relation metadata changed");
    expect(c->absentVersion == 0 && c->absentChangeset == 0 && c->absentUid == 0 && c->absentUser.empty(), "absent metadata did not read as defaults");
  }
  std::remove(xml.c_str()); std::remove(pbf.c_str());

  for (const std::string& type : {std::string("way"), std::string("relation")}) {
    const std::string incomplete = header +
        fixedOsmTsvRow({"object","relation","30","","","","","","","","","","","","","",""}) +
        fixedOsmTsvRow({"relation-member","relation","30","0","","","",type,"99","missing","","","","","","",""});
    expectRuntimeError([&incomplete]() {
      petrimaps::OsmPrimitiveStore missing;
      petrimaps::OsmSourceObjectTsvReader input(&missing);
      input.parse(incomplete.data(), incomplete.size()); input.finish();
    }, "fixed TSV accepted a missing relation member");
  }
}

void testRejectsFixedOsmObjectsOutOfTypeOrder() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "relation", "30", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "way", "20", "", "", "", "", "",
          "", "", "", "", "", "", "", "", ""});

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "fixed TSV accepted objects in reverse type order");
}

void testRejectsFixedOsmObjectsOutOfIdOrder() {
  petrimaps::OsmPrimitiveStore store;
  petrimaps::OsmSourceObjectTsvReader reader(&store);

  const std::string tsv =
      fixedOsmTsvRow({
          "record_kind", "osm_type", "osm_id", "sequence",
          "tag_key", "tag_value", "node_ref", "member_type",
          "member_ref", "member_role", "lon", "lat",
          "version", "timestamp", "changeset", "uid", "user"}) +
      fixedOsmTsvRow({
          "object", "node", "11", "", "", "", "", "",
          "", "", "7.9", "47.9", "", "", "", "", ""}) +
      fixedOsmTsvRow({
          "object", "node", "10", "", "", "", "", "",
          "", "", "7.8", "47.9", "", "", "", "", ""});

  expectRuntimeError(
      [&reader, &tsv]() {
        reader.parse(tsv.data(), tsv.size());
        reader.finish();
      },
      "fixed TSV accepted node IDs in reverse order");
}
}  // namespace

int main(int argc, char** argv) {
  if (argc == 4 && std::string(argv[1]) == "--compare-osm") {
    struct GraphCollector : osmium::handler::Handler {
      std::vector<std::string> objects;
      void common(std::ostringstream& out, const osmium::OSMObject& object) {
        out << object.id() << ':' << object.version() << ':'
            << object.changeset() << ':' << object.uid() << ':' << object.user();
        for (const auto& tag : object.tags()) out << "|t:" << tag.key() << '=' << tag.value();
      }
      void node(const osmium::Node& node) {
        std::ostringstream out; out << "node:"; common(out, node);
        out << ':' << node.location().x() << ':' << node.location().y();
        objects.push_back(out.str());
      }
      void way(const osmium::Way& way) {
        std::ostringstream out; out << "way:"; common(out, way);
        for (const auto& ref : way.nodes()) out << "|n:" << ref.ref();
        objects.push_back(out.str());
      }
      void relation(const osmium::Relation& relation) {
        std::ostringstream out; out << "relation:"; common(out, relation);
        for (const auto& member : relation.members())
          out << "|m:" << static_cast<int>(member.type()) << ':' << member.ref() << ':' << member.role();
        objects.push_back(out.str());
      }
    };
    GraphCollector xml, pbf;
    const auto read = [](const char* path, GraphCollector& collector) {
      osmium::io::Reader reader(path);
      while (osmium::memory::Buffer buffer = reader.read()) osmium::apply(buffer, collector);
      reader.close();
    };
    read(argv[2], xml); read(argv[3], pbf);
    expect(!xml.objects.empty() && xml.objects == pbf.objects,
           "XML and PBF graphs differ or are empty");
    return 0;
  }
  if (argc == 4 && std::string(argv[1]) == "--geometry-benchmark") {
    const auto objects = static_cast<size_t>(std::stoull(argv[2]));
    const auto points = static_cast<size_t>(std::stoull(argv[3]));
    expect(objects > 0 && points >= 2 && objects * points <= 1000000,
           "geometry benchmark requires positive objects and 2..1000000 total points");
    std::ofstream sink("/dev/null");
    expect(sink.good(), "cannot open output sink");
    petrimaps::OsmTsvToXmlExporter exporter(sink);
    const std::string header = "?osm_id\t?a\t?b\t?hasgeometry\n";
    exporter.parse(header.data(), header.size());
    size_t maxWktBytes = 0, inputBytes = header.size();
    const auto start = std::chrono::steady_clock::now();
    for (size_t i = 0; i < objects; ++i) {
      std::ostringstream wkt;
      wkt << std::fixed << std::setprecision(6) << "LINESTRING(";
      for (size_t j = 0; j < points; ++j) {
        if (j) wkt << ',';
        wkt << 7.0 + static_cast<double>(i * points + j) / 1000000.0 << " 47.0";
      }
      wkt << ')';
      const auto geometry = wkt.str();
      maxWktBytes = std::max(maxWktBytes, geometry.size());
      const auto row = "osmway:" + std::to_string(100000000 + i) +
                       "\tosmkey:highway\tservice\t" + geometry + "\n";
      inputBytes += row.size();
      exporter.parse(row.data(), row.size());
    }
    exporter.finish();
    const auto elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    std::cout << "objects=" << objects << " points_per_object=" << points
              << " input_bytes=" << inputBytes << " max_wkt_bytes=" << maxWktBytes
              << " index_entries=" << exporter.coordinateIndexSize()
              << " seconds=" << elapsed << std::endl;
    return 0;
  }
  if (argc == 3 && std::string(argv[1]) == "--insert-benchmark") {
    const auto count = static_cast<size_t>(std::stoull(argv[2]));
    petrimaps::OsmPrimitiveStore store;
    const auto start = std::chrono::steady_clock::now();
    for (size_t i = 1; i <= count; ++i) {
      const auto id = static_cast<int64_t>(i);
      const petrimaps::OsmNode node{id, 7.0, 47.0, {}, {}};
      const petrimaps::OsmWay way{id, {id}, {}, {}};
      petrimaps::OsmRelation relation;
      relation.id = id;
      relation.members.push_back({"way", id, ""});
      store.insertNode(node);
      store.insertWay(way);
      store.insertRelation(relation);
      store.insertNode(node);
      store.insertWay(way);
      store.insertRelation(relation);
    }
    const auto elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - start).count();
    std::ostringstream xml;
    petrimaps::writeOsmXml(store, xml);
    uint64_t hash = 14695981039346656037ull;
    for (unsigned char byte : xml.str()) hash = (hash ^ byte) * 1099511628211ull;
    std::cout << "per_type=" << count << " seconds=" << elapsed
              << " xml_fnv1a=" << hash << std::endl;
    return 0;
  }
  if (argc == 3 && std::string(argv[1]) == "--resolver-test") {
    const std::string url = argv[2];
    const auto slash = url.rfind('/');
    const std::string scenario = url.substr(slash + 1);
    petrimaps::OsmPrimitiveStore store;
    petrimaps::OsmRelation root;
    root.id = 1;
    root.members.push_back({"relation", 2, "child"});
    store.insertRelation(root);
    petrimaps::OsmQleverResolutionLimits limits;
    limits.maxIdsPerRequest = 1;
    if (scenario == "rounds") limits.maxRounds = 1;
    if (scenario == "depth") limits.maxRelationDepth = 1;
    if (scenario == "objects") limits.maxObjects = 2;
    if (scenario == "batch-zero") limits.maxIdsPerRequest = 0;
    try {
      petrimaps::resolveQleverOsmReferencesIntoStore(url, &store, "", limits);
      expect(scenario == "success" || scenario.find("retry-") == 0,
             "resolver unexpectedly succeeded");
      expect(store.getRelations().size() == 3 && store.getWays().size() == 2 &&
                 store.getNodes().size() == 2 &&
                 petrimaps::findUnresolvedOsmReferences(store).empty(),
             "resolver did not build the complete shared graph");
      expect(store.getWays()[0].nodeRefs == std::vector<int64_t>({10, 11}) &&
                 store.getWays()[1].nodeRefs == std::vector<int64_t>({10, 11}),
             "shared way references changed");
      std::ostringstream xml;
      petrimaps::writeOsmXml(store, xml);
      const auto output = xml.str();
      const auto pos = output.find("<node id=\"10\"");
      expect(pos != std::string::npos && output.find("<node id=\"10\"", pos + 1) == std::string::npos,
             "shared node must be exported once");
    } catch (const std::exception& error) {
      std::string expected;
      if (scenario == "missing") expected = "made no progress";
      if (scenario == "rounds") expected = "maxRounds=1";
      if (scenario == "depth") expected = "maxRelationDepth=1";
      if (scenario == "objects") expected = "maxObjects=2";
      if (scenario == "batch-zero") expected = "maxIdsPerRequest must be greater than zero";
      if (scenario == "http-error" || scenario == "http-long") {
        expected = "QLever backend returned status code 503";
        expectContains(error.what(), "simulated backend overload",
                       "backend error body was not reported");
        expectContains(error.what(), "node batch 1 failed (1 IDs, first=10, last=10",
                       "failed batch details missing");
        expectContains(error.what(), "first_byte=", "HTTP timing missing");
        if (scenario == "http-long") {
          expectContains(error.what(), "[response truncated]",
                         "long backend error was not marked truncated");
          expect(std::string(error.what()).size() < 4600,
                 "backend error exceeded diagnostic limit");
        }
      }
      if (scenario == "bad-tsv") expected = "Invalid node TSV header";
      if (scenario == "http-400") expected = "QLever backend returned status code 400";
      if (expected.empty() || std::string(error.what()).find(expected) == std::string::npos) throw;
      if (scenario == "http-error" || scenario == "http-long" || scenario == "bad-tsv" || scenario == "http-400") {
        const std::string message = error.what();
        const std::string prefix = "Failed query saved to ";
        const auto start = message.find(prefix);
        expect(start != std::string::npos, "failed query path missing");
        const auto end = message.find(". ", start + prefix.size());
        expect(end != std::string::npos, "failed query path malformed");
        const auto path = message.substr(start + prefix.size(), end - start - prefix.size());
        expect(readFixture(path) == petrimaps::buildQleverNodeBatchQuery({10}),
               "saved query differs from failed batch query");
        expect(std::remove(path.c_str()) == 0, "could not remove test query file");
      }
    }
    return 0;
  }
  testGroupsRowsByOsmId();
  testNormalizesQuestionMarkColumns();
  testNormalizesSparqlLiteralValues();
  testNormalizesOsmKeyIris();
  testRejectsConflictingWkt();
  testRejectsConflictingTagValue();
  testRejectsUnorderedOsmIds();
  testStreamingReaderAcrossChunks();
  testStreamingReaderNormalizesLiteralValues();
  testStreamingReaderGroupsRowsByOsmId();
  testConvertsWktToOsmPrimitives();
  testPrimitiveBuilderKeepsIdsAcrossObjects();
  testConvertsSimplePolygonToWay();
  testConvertsPolygonWithHoleToMultipolygonRelation();
  testConvertsMultiPolygonToMultipolygonRelation();
  testConvertsMultiPointToRelation();
  testConvertsMultiLineStringToRelation();
  testConvertsGeometryCollectionToRelation();
  testWritesOsmXml();
  testWritesOsmNodeToPbf();
  testWritesOsmWayToPbf();
  testWritesOsmRelationToPbf();
  testWritesOsmMetadataToXml();
  testEscapesOsmXmlTagValues();
  testWritesOsmXmlFile();
  testWritesOsmXmlInPrimitiveBatches();
  testWritesOsmRelationXml();
  testWritesSourceObjectGraphXml();
  testPreservesNestedRelationGraphSemanticsInXml();
  testDeduplicatesSourcePrimitivesById();
  testPrimitiveIndexPreservesIdentityAndCopies();
  testFindsUnresolvedOsmReferences();
  testBuildsGeometryProbeQuery();
  testBuildsGeometryExportQueryWithAlias();
  testBuildsGeometryExportQueryWithOsmId();
  testRejectsGeometryQueryWithoutSelect();
  testBuildsQleverWayBatchQuery();
  testBuildsQleverNodeBatchQuery();
  testBuildsQleverRelationBatchQuery();
  testBuildsOhmBatchQueries();
  testReadsOsmMetadataFromTsv();
  testRejectsConflictingOsmMetadataFromTsv();
  testQleverResolverSkipsCompleteStore();
  testQleverResolverSkipsCompleteRelationCycle();
  testQleverResolverHonorsLimitsBeforeNetworkRequest();
  testQleverResolverHonorsRelationDepthBeforeNetworkRequest();
  testReadsOsmIrisInRelationTsv();
  testReadsRelationMembersFromTsv();
  testCollectsRelationTsvIntoPrimitiveStore();
  testPreservesTurnRestrictionSemanticsFromTsvToXml();
  testCollectsWayTsvIntoPrimitiveStore();
  testJoinsSplitQleverTagValues();
  testCollectsNodeTsvIntoPrimitiveStore();
  testCollectsQleverWktNodeTsvIntoPrimitiveStore();
  testCollectsHttpsQleverWktNodeTsvIntoPrimitiveStore();
  testRejectsInvalidRelationTsv();
  testStreamsTsvDirectlyToOsmXml();
  testParsesTypedSourcePrimitiveRoots();
  testParsesLegacyRelationRootsAsSourcePrimitiveRoots();
  testRejectsInvalidSourcePrimitiveRoots();
  testReadsFixedOsmObjectRowsInChunks();
  testRejectsForeignFieldsInFixedOsmObjectRow();
  testRejectsForeignFieldsInFixedOsmTagRow();
  testReadsFixedOsmWayNodeRowsInOrder();
  testRejectsNonContiguousFixedOsmWayNodeSequence();
  testReadsFixedOsmRelationMembersInOrder();
  testRejectsNonContiguousFixedRelationMemberSequence();
  testAcceptsClosedFixedOsmSourceObjectGraph();
  testRejectsUnclosedFixedOsmSourceObjectGraph();
  testWritesClosedFixedOsmTsvToPbf();
  testFixedTsvXmlPbfAdditionalCases();
  testRejectsFixedOsmObjectsOutOfTypeOrder();
  testRejectsFixedOsmObjectsOutOfIdOrder();

  std::cout << "All OSM object reconstruction tests passed." << std::endl;
  return 0;
}
