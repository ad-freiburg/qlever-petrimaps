// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Patrick Brosi <brosi@informatik.uni-freiburg.de>

#ifndef PETRIMAPS_GEOMCACHE_H_
#define PETRIMAPS_GEOMCACHE_H_

#include <curl/curl.h>

#include <atomic>
#include <chrono>
#include <fstream>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "qlever-petrimaps/Misc.h"
#include "util/BlockReader.h"
#include "util/geo/Geo.h"
#include "util/log/Log.h"

namespace petrimaps {

const static std::string RASTER_META_QUERY_DEFAULT =
    "PREFIX wp: <https://wald.cs.uni-freiburg.de/ontology#>"
    "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>"
    "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>"
    "SELECT ?s ?w ?h WHERE {"
    "  ?s wp:fieldHeight ?h ."
    "  ?s wp:fieldWidth ?w ."
    "}";

const static std::string FILL_QUERY_DEFAULT =
    "PREFIX geo: <http://www.opengis.net/ont/geosparql#> "
    "SELECT ?geometry WHERE {"
    " ?subject geo:asWKT ?geometry "
    " FILTER (!ql:isGeoPoint(?geometry)) "
    "} INTERNAL SORT BY ?geometry";

const static std::string FILL_QUERY_WDTP625 =
    "PREFIX wdt: <http://www.wikidata.org/prop/direct/> "
    "SELECT ?geometry WHERE {"
    " ?subject wdt:P625 ?geometry"
    " FILTER (!ql:isGeoPoint(?geometry)) "
    "} INTERNAL SORT BY ?geometry";

const static std::string FILL_QUERY_WDTP625_SERVICE =
    "PREFIX wdt: <http://www.wikidata.org/prop/direct/> "
    "SELECT ?geometry WHERE {"
    " SERVICE <https://qlever.cs.uni-freiburg.de/api/wikidata> {"
    "  SELECT ?geometry WHERE {"
    "   ?subject wdt:P625 ?geometry"
    "   FILTER (!ql:isGeoPoint(?geometry)) "
    " } INTERNAL SORT BY ?geometry"
    " }"
    "}";

inline std::string getFillQuery(const std::string& backend) {
  auto backendName = util::split(backend, '/').back();
  if (backendName.rfind("wikidata", 0) == 0) return FILL_QUERY_WDTP625;
  if (backendName.rfind("gbif", 0) == 0) return FILL_QUERY_WDTP625;
  if (backendName.rfind("dblp-plus", 0) == 0) return FILL_QUERY_WDTP625;
  if (backendName.rfind("dblp", 0) == 0) return FILL_QUERY_WDTP625_SERVICE;
  return FILL_QUERY_DEFAULT;
}

struct GeomCacheConfig {
  std::string backend;
  std::string fillQuery;
  std::string rasterMetaQuery = RASTER_META_QUERY_DEFAULT;

  std::string getHash() const {
    std::hash<std::string> hashF;
    return std::to_string(hashF(backend + fillQuery + rasterMetaQuery));
  }

  std::string toJSON() const {
    std::stringstream ss;
    ss << "{\"backend\": \"" << util::jsonStringEscape(backend) << "\"";
    ss << ",\"fillQuery\": \"" << util::jsonStringEscape(fillQuery) << "\"";
    ss << "}";
    return ss.str();
  }
};

inline bool operator==(const GeomCacheConfig& l, const GeomCacheConfig& r) {
  return l.backend == r.backend && l.fillQuery == r.fillQuery;
}

inline bool operator!=(const GeomCacheConfig& l, const GeomCacheConfig& r) {
  return !(l == r);
}

typedef std::vector<util::geo::Point<int16_t>,
                    util::no_init_allocator<util::geo::Point<int16_t>>>
    LinePoints;

class GeomCache {
 public:
  GeomCache()
      : _config(),
        _maxMemory(-1),
        _cacheDir(util::getTmpDir()),
        _persistOnDisk(false),
        _curRow(0) {}

  GeomCache(const GeomCacheConfig& config, size_t maxMemory,
            const std::string& cacheDir, bool persistOnDisk, bool lazy = false)
      : _config(config),
        _maxMemory(maxMemory),
        _cacheDir(cacheDir.empty() ? util::getTmpDir() : cacheDir),
        _persistOnDisk(persistOnDisk),
        _curRow(0),
        _lazy(lazy) {
    // A lazy backend cache never fills, there is nothing to report progress on.
    if (_lazy) _loadStatusStage = Finished;
  }

  // A cache for the geometries of a single query, with the settings of the
  // backend cache (URL, point format, raster meta data, index hash) but an own
  // fill query, see `fill` and `Requestor::lazyFillQuery`. It is never
  // persisted on disk.
  GeomCache(const GeomCache& backendCache, const std::string& fillQuery)
      : _config(backendCache._config),
        _maxMemory(backendCache._maxMemory),
        _cacheDir(backendCache._cacheDir),
        _persistOnDisk(false),
        _indexHash(backendCache._indexHash),
        _geoPointFormat(backendCache._geoPointFormat),
        _rasterMeta(backendCache._rasterMeta),
        _curRow(0),
        _lazy(true) {
    _config.fillQuery = fillQuery;
    _loadStatusStage = Finished;
  }

  ~GeomCache() {
    closeQidToIdOut();
    closeLinePoints();
  }

  // owns file descriptors, must not be copied
  GeomCache(const GeomCache&) = delete;
  GeomCache& operator=(const GeomCache&) = delete;

  GeomCache& operator=(GeomCache&& o) {
    _config = o._config;
    _lineBoxes = std::move(o._lineBoxes);
    closeLinePoints();
    _linePoints = std::move(o._linePoints);
    _lines = std::move(o._lines);
    _points = std::move(o._points);
    _qidToId = std::move(o._qidToId);
    _dangling = o._dangling;
    _state = o._state;
    return *this;
  };

  bool ready() const {
    _m.lock();
    bool ready = _ready;
    _m.unlock();
    return ready;
  }

  std::string load();

  // Fetch the geometries of the fill query from the backend (no disk cache
  // involved), used for the per-query caches in lazy mode.
  void fill();

  // In lazy mode, the backend cache stays empty and each query gets a cache of
  // its own with only the non-point geometries of its result.
  bool isLazy() const { return _lazy; }

  size_t getNumRows() const { return _numRows; }

  void request();
  size_t requestSize();
  void requestPart(size_t offset);

  void requestIds();
  void requestIdPart(size_t offset);

  void parse(const char*, size_t size);
  void parseIds(const char*, size_t size);
  void parseCount(const char*, size_t size);

  std::pair<std::vector<std::pair<GID_TYPE, ROW_TYPE>>, size_t> getRelObjects(
      const std::vector<IdMapping>& id) const;

  const GeomCacheConfig& getConfig() const { return _config; }

  // The datatype value this backend uses for points and how it encodes their
  // coordinates, see `RequestReader::requestGeoPointFormat`.
  GeoPointFormat getGeoPointFormat() const { return _geoPointFormat; }

  // read the points of the point objects in objs from disk into out, out[i]
  // is the point of objs[i], entries of non-point objects are undefined
  void readPoints(
      const std::vector<std::pair<GID_TYPE, ROW_TYPE>>& objs,
      std::vector<util::geo::FPoint,
                  util::no_init_allocator<util::geo::FPoint>>* out) const;

  // read lineId points from disk into a buffer
  void readLinePoints(LINEID_TYPE lineId, LinePoints* buf) const;

  // the bounding box of a line, NOT exact, may be rounded outward b/o prec loss
  util::geo::DBox getLineBBox(LINEID_TYPE lineId) const {
    LineBox b = _lineBoxes[lineId];
    uint64_t offX = b & LINE_BOX_COORD_MASK;
    uint64_t offY = (b >> LINE_BOX_Y_SHIFT) & LINE_BOX_COORD_MASK;
    double x = LINE_BOX_ORIGIN + static_cast<double>(offX);
    double y = LINE_BOX_ORIGIN + static_cast<double>(offY);
    double w = unpackLineBoxSize((b >> LINE_BOX_W_SHIFT) & LINE_BOX_EXP_MASK);
    double h = unpackLineBoxSize((b >> LINE_BOX_H_SHIFT) & LINE_BOX_EXP_MASK);
    return util::geo::DBox(util::geo::DPoint(x, y),
                           util::geo::DPoint(x + w, y + h));
  }

  bool isArea(LINEID_TYPE lineId) const {
    return _lineBoxes[lineId] & LINE_IS_AREA;
  }

  bool isInnerArea(LINEID_TYPE lineId) const {
    return _lineBoxes[lineId] & LINE_IS_INNER_AREA;
  }

  struct DiskOffsets {
    size_t points;
    size_t linePoints;
    size_t lines;
    size_t qidToId;
  };

  DiskOffsets serializeToDisk(const std::string& fname) const;

  void fromDisk(const std::string& fname);

  bool setConfig(const GeomCacheConfig& cfg) {
    if (_config.fillQuery != cfg.fillQuery) {
      _config = cfg;
      return true;
    }
    return false;
  }

  static std::string indexHashFromDisk(const std::string& fname);
  static std::string fillQueryFromDisk(const std::string& fname);

  std::pair<double, double> getRasterMeta(size_t did) const;

  double getLoadStatusPercent(bool total);
  double getLoadStatusPercent() { return getLoadStatusPercent(false); };
  int getLoadStatusStage();
  size_t getTotalProgress();
  size_t getCurrentProgress();

 private:
  // Get the right SPARQL query for the given backend.
  const std::string& getFillQuery() const;
  std::string getCountQuery() const;

  std::string requestIndexHash();
  GeoPointFormat requestGeoPointFormat();
  void requestRasterMeta();

  std::string queryFields(std::string query, size_t offset, size_t limit) const;

  void addPolygon(const util::geo::Polygon<double>& p, size_t* i);
  void addMultiPoint(const util::geo::MultiPoint<double>& mp, size_t* i);
  void addMultiLineString(const util::geo::MultiLine<double>& ml, size_t* i);
  void addLineString(const util::geo::Line<double>& l, size_t* i);
  void addMultiPolygon(const util::geo::MultiPolygon<double>& mp, size_t* i);

  void insertLine(const util::geo::DLine& l, bool isArea, bool isInner = false);

  static util::geo::DPoint projD(const util::geo::DPoint& p,
                                 util::geo::CRSType sourceCRS) {
    return util::geo::projectToWebMerc<double>(p, sourceCRS);
  }

  // Fetch the geometries from the backend and serialize them into a temporary
  // (immediately unlinked) cache file in the cache dir.
  void buildInTmpFile();

  void openLinePoints(const std::string& fname, size_t linePointsOff,
                      size_t numLinePoints, size_t linesOff, size_t numLines);
  void closeLinePoints();
  void buildLineMetas();

  static int cmpQidToId(const void* a, const void* b);

  void readPlaceholder();
  void writeQidToId(const IdMapping& idm);
  void flushQidToIdOut();
  void closeQidToIdOut();

  // 26 bits of ll x
  // 26 bits of ll y
  // 5 bit e so that 2^e is the box width
  // 5 bit e so that 2^e is the box heigh
  // 2 bit line flags
  typedef uint64_t LineBox;

  static const int64_t LINE_BOX_ORIGIN = -20037509;

  static const uint64_t LINE_BOX_COORD_BITS = 26;
  static const uint64_t LINE_BOX_EXP_BITS = 5;
  static const uint64_t LINE_BOX_COORD_MASK =
      (uint64_t(1) << LINE_BOX_COORD_BITS) - 1;
  static const uint64_t LINE_BOX_EXP_MASK =
      (uint64_t(1) << LINE_BOX_EXP_BITS) - 1;

  static const uint64_t LINE_BOX_Y_SHIFT = LINE_BOX_COORD_BITS;
  static const uint64_t LINE_BOX_W_SHIFT = 2 * LINE_BOX_COORD_BITS;
  static const uint64_t LINE_BOX_H_SHIFT = LINE_BOX_W_SHIFT + LINE_BOX_EXP_BITS;

  static const uint64_t LINE_IS_AREA = uint64_t(1) << 62;
  static const uint64_t LINE_IS_INNER_AREA = uint64_t(1) << 63;

  static LineBox packLineBox(const util::geo::I32Box& box, bool isArea,
                             bool isInner);
  static uint64_t packLineBoxSize(int64_t size);
  static double unpackLineBoxSize(uint64_t exp) {
    return static_cast<double>(uint64_t(1) << exp);
  }

  static const size_t QID_TO_ID_OUT_BUF = 64 * 1024;
  static const size_t QID_TO_ID_SORT_MEM = 512 * 1024 * 1024;

  // configuration
  GeomCacheConfig _config;
  size_t _maxMemory;
  std::string _cacheDir;
  bool _persistOnDisk;

  // backend meta data
  std::string _indexHash;
  GeoPointFormat _geoPointFormat;
  std::map<size_t, std::pair<double, double>> _rasterMeta;

  // load state and progress
  mutable std::mutex _m;
  bool _ready = false;

  enum _LoadStatusStages { Parse = 1, ParseIds, FromFile, Finished };
  _LoadStatusStages _loadStatusStage = Parse;

  size_t _totalSize = 0;
  std::atomic<size_t> _curRow;

  // geometries on disk (ON DISK)
  util::BlockReader<util::geo::FPoint> _points;
  util::BlockReader<util::geo::Point<int16_t>> _linePoints{1024 * 1024};
  util::BlockReader<size_t> _lines;
  util::IndexedBlockReader<IdMapping> _qidToId;

  // line meta data (IN MEMORY)
  std::vector<LineBox, util::no_init_allocator<LineBox>> _lineBoxes;

  // tmp files for building
  int _pointsTmpFd = -1;
  int _linePointsTmpFd = -1;
  int _linesTmpFd = -1;

  std::fstream _pointsF;
  std::fstream _linePointsF;
  std::fstream _linesF;
  std::fstream _qidToIdF;

  size_t _pointsFSize;
  size_t _linePointsFSize;
  size_t _linesFSize;
  size_t _qidToIdFSize;

  // parser states
  std::string _dangling, _prev, _raw;
  ParseState _state;
  uint8_t _curByte;
  ID _curId;
  size_t _curUniqueGeom;
  size_t _geometryDuplicates = 0;

  size_t _lastBytesReceived;
  std::chrono::time_point<std::chrono::high_resolution_clock> _lastReceivedTime;

  size_t _lastQid = -1;
  IdMapping _lastQidToId;

  IdMapping _nextPlaceholder;
  bool _hasNextPlaceholder = false;
  size_t _placeholdersRead = 0;

  int _qidToIdOutFd = -1;
  size_t _qidToIdOutSize = 0;
  std::vector<IdMapping> _qidToIdOutBuf;
  QLEVER_ID_TYPE _qidToIdOutLastQid = 0;
  bool _qidToIdOutSorted = true;

  bool _lazy = false;

  // number of rows of the fill query, set in `requestIds` in lazy mode
  size_t _numRows = 0;
};
}  // namespace petrimaps

#endif  // PETRIMAPS_GEOMCACHE_H_
