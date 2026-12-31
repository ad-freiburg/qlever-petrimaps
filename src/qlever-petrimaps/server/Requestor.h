// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Patrick Brosi <brosi@informatik.uni-freiburg.de>

#ifndef PETRIMAPS_SERVER_REQUESTOR_H_
#define PETRIMAPS_SERVER_REQUESTOR_H_

#include <chrono>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "qlever-petrimaps/GeomCache.h"
#include "qlever-petrimaps/Grid.h"
#include "qlever-petrimaps/Misc.h"
#include "qlever-petrimaps/server/RenderContext.h"
#include "util/geo/Geo.h"
#include "util/log/Log.h"

namespace petrimaps {

static const size_t NO_COL = std::numeric_limits<size_t>::max();

struct LayerConfig {
  std::string geomField = "";
  std::string id = "";
  std::string name = "";
  std::string group = "";
  std::string valueField = "";
  std::string rasterMetaField = "";
  std::string toggle = "";
  bool enabled = true;
  // If true, each geometry is shown only once, with the first of its result
  // rows, no matter in how many rows it occurs.
  bool distinct = false;
  double rasterW = 10;
  double rasterH = 10;
  std::string color = "3388ff";
  std::string colorscheme = "spectralexp";
  std::string style = "auto";
  ObjectStyle objectStyle;
};

struct RequestorConfig {
  std::string query;
  std::vector<LayerConfig> layers;

  std::string getHash() const {
    std::hash<std::string> hashF;
    std::string layersStr;
    for (const auto& layer : layers)
      layersStr += layer.geomField + "|" + layer.valueField + "|" +
                   layer.group + "|" + std::to_string(layer.rasterW) + "|" +
                   std::to_string(layer.rasterH) + "|" + layer.color + "|" +
                   layer.id + "|" + layer.name + "|" + layer.style + "|" +
                   layer.colorscheme + "|" + layer.toggle + "|" +
                   layer.rasterMetaField + "|" + (layer.enabled ? "1" : "0") +
                   "|" + (layer.distinct ? "1" : "0");
    return std::to_string(hashF(query + layersStr));
  }
};

struct ResObj {
  // the geometry
  util::geo::MultiPoint<double> point;
  util::geo::MultiLine<double> line;
  util::geo::MultiPolygon<double> poly;
};

class Requestor {
 public:
  Requestor() : _maxMemory(-1) {}
  Requestor(std::shared_ptr<const GeomCache> cache, RequestorConfig rcfg,
            size_t maxMemory)
      : _cache(cache),
        _rcfg(rcfg),
        _maxMemory(maxMemory),
        _createdAt(std::chrono::system_clock::now()) {
    auto columns = getColumns(_cache->getConfig().backend, _rcfg.query);
    for (size_t i = 0; i < columns.size(); i++) _columnsMap[columns[i]] = i;

    // try to make geom cols, value cols and raster cols unique
    std::map<std::string, size_t> geomColToGid, valueColToVid, rasterColToRid;

    // a geom column has one object set for its layers that show each
    // geometry once and one for its other layers
    std::map<std::pair<size_t, bool>, size_t> objectSetToGid;

    // grids can only be unique per combination of (gid, vid)
    std::map<std::pair<size_t, size_t>, size_t> gridSetIdx;

    // logic here: there a user-layers (in _rcfg.layers), but these may
    // share geom columns, layer columns and raster columns. These are made
    // unique, and an additional mapping layer lid -> gid, lid -> vid and lid
    // ->rid is added
    for (const auto& layer : _rcfg.layers) {
      // if the field was not found at all in the column map, simply ignore it
      if (!_columnsMap.count(layer.geomField)) continue;

      std::pair<size_t, bool> objectSet{
          uniqueCol(layer.geomField, &_geomColumns, &geomColToGid),
          layer.distinct};
      auto objectSetIt = objectSetToGid.find(objectSet);
      if (objectSetIt == objectSetToGid.end()) {
        _objectSets.push_back(objectSet);
        objectSetIt =
            objectSetToGid.insert({objectSet, _objectSets.size() - 1}).first;
      }
      size_t gid = objectSetIt->second;
      size_t vid =
          _columnsMap.count(layer.valueField)
              ? uniqueCol(layer.valueField, &_valueColumns, &valueColToVid)
              : NO_COL;
      size_t rid = _columnsMap.count(layer.rasterMetaField)
                       ? uniqueCol(layer.rasterMetaField, &_rasterMetaColumns,
                                   &rasterColToRid)
                       : NO_COL;

      std::pair<size_t, size_t> gridKey{gid, vid};
      auto gridIt = gridSetIdx.find(gridKey);
      if (gridIt == gridSetIdx.end()) {
        _gridSets.push_back(gridKey);
        gridIt = gridSetIdx.insert({gridKey, _gridSets.size() - 1}).first;
      }

      _layers.push_back(layer);
      _layerIdToLid[layer.id] = _layers.size() - 1;
      _geomFieldToLid[layer.geomField].push_back(_layers.size() - 1);

      _lidToObject.push_back(gid);
      _lidToValue.push_back(vid);
      _lidToRaster.push_back(rid);
      _lidToGrid.push_back(gridIt->second);
    }

    LOG(util::LogLevel::INFO)
        << "[REQUESTOR] " << _layers.size() << " layers, "
        << _geomColumns.size() << " unique geom columns, "
        << _objectSets.size() << " object sets, "
        << _valueColumns.size() << " unique value columns, "
        << _rasterMetaColumns.size() << " raster columns, " << _gridSets.size()
        << " unique grid sets";
  }

  void request(const std::string& remoteAddr);

  std::vector<std::pair<std::string, std::string>> requestRow(
      uint64_t row, const std::string& remoteAddr) const;

  void requestRows(
      std::function<
          void(std::vector<std::vector<std::pair<std::string, std::string>>>)>
          cb,
      const std::string& remoteAddr) const;

  const petrimaps::Grid<OID_TYPE, float, float>& getPointGrid(
      size_t lid) const {
    return _pgrid[_lidToGrid[lid]];
  }

  const petrimaps::Grid<OID_TYPE, float, float>& getLineGrid(size_t lid) const {
    return _lgrid[_lidToGrid[lid]];
  }

  const petrimaps::Grid<util::geo::Point<uint8_t>, float, float>&
  getLinePointGrid(size_t lid) const {
    return _lpgrid[_lidToGrid[lid]];
  }

  const petrimaps::Grid<OID_TYPE, float, float>& getAreaGrid(size_t lid) const {
    return _agrid[_lidToGrid[lid]];
  }

  const std::vector<std::pair<GID_TYPE, ROW_TYPE>>& getObjects(
      size_t lid) const {
    return _objects[_lidToObject[lid]];
  }

  const std::pair<GID_TYPE, ROW_TYPE>& getObject(size_t lid,
                                                 OID_TYPE oid) const {
    return _objects[_lidToObject[lid]][oid];
  }

  const std::vector<std::pair<util::geo::FPoint, ROW_TYPE>>& getDynamicPoints(
      size_t lid) const {
    return _dynamicPoints[_lidToObject[lid]];
  }

  const std::pair<OID_TYPE, std::pair<size_t, size_t>>& getCluster(
      size_t lid, OID_TYPE oid) const {
    const size_t gid = _lidToObject[lid];
    size_t cid = oid - _objects[gid].size() - _dynamicPoints[gid].size();
    return _clusterObjects[gid][cid];
  }

  const util::geo::FPoint& getCPoint(size_t lid, OID_TYPE oid) const {
    return _objectPoints[_lidToObject[lid]][oid];
  }

  const util::geo::FPoint& getDPoint(size_t lid, OID_TYPE oid) const {
    const size_t gid = _lidToObject[lid];
    return _dynamicPoints[gid][oid - _objects[gid].size()].first;
  }

  const util::geo::FPoint& getPoint(size_t lid, OID_TYPE oid) const {
    if (oid < _objects[_lidToObject[lid]].size()) return getCPoint(lid, oid);
    return getDPoint(lid, oid);
  }

  size_t getRow(size_t lid, OID_TYPE oid) const {
    const size_t gid = _lidToObject[lid];
    if (isCluster(lid, oid)) oid = getCluster(lid, oid).first;
    if (oid >= _objects[gid].size())
      return _dynamicPoints[gid][oid - _objects[gid].size()].second;
    return _objects[gid][oid].second;
  }

  bool isCluster(size_t lid, OID_TYPE oid) const {
    return oid >= getObjects(lid).size() + getDynamicPoints(lid).size();
  }

  bool isDynamicPoint(size_t lid, OID_TYPE oid) const {
    return oid >= getObjects(lid).size() && !isCluster(lid, oid);
  }

  bool isPoint(size_t lid, OID_TYPE oid) const {
    return (oid < getObjects(lid).size() &&
            getObjects(lid)[oid].first < I_OFFSET) ||
           isDynamicPoint(lid, oid);
  }

  bool isValidOId(size_t lid, OID_TYPE oid) const {
    return oid < getObjects(lid).size() + getDynamicPoints(lid).size();
  }

  util::geo::DBox getLineBBox(GID_TYPE gid) const {
    return _cache->getLineBBox(LINEID_TYPE{gid - I_OFFSET});
  }

  const ResObj getGeom(size_t lid, OID_TYPE oid, double rad) const;

  util::geo::MultiPolygon<double> geomPolyGeoms(size_t lid, OID_TYPE oid,
                                                double eps) const;
  util::geo::MultiLine<double> geomLineGeoms(size_t lid, OID_TYPE oid,
                                             double eps) const;
  util::geo::MultiPoint<double> geomPointGeoms(size_t lid, OID_TYPE oid,
                                               double res) const;

  util::geo::DLine extractLineGeom(GID_TYPE gid, double minD = 0) const;
  bool isArea(GID_TYPE gid) const;
  bool isInnerArea(GID_TYPE gid) const;

  // total number of objects over all distinct geometry columns
  size_t getNumObjects() const {
    size_t ret = 0;
    for (size_t gid = 0; gid < _numObjects.size(); gid++)
      ret += _numObjects[gid];

    return ret;
  }
  size_t getNumObjects(size_t lid) const {
    return _numObjects[_lidToObject[lid]];
  }
  util::geo::DPoint clusterGeom(size_t lid, OID_TYPE oid, double res) const;

  static std::vector<std::string> getColumns(const std::string& backend,
                                             std::string query);

  double getVal(size_t lid, OID_TYPE oid) const;
  std::pair<double, double> getRasterMetas(size_t lid, OID_TYPE oid) const;

  size_t getNumLayers() const { return _layers.size(); }
  bool lineIntersects(GID_TYPE gid, const util::geo::DBox& bbox) const;

  const std::vector<LayerConfig>& getLayers() const { return _layers; }

  size_t getLidById(const std::string& id) {
    auto it = _layerIdToLid.find(id);
    if (it == _layerIdToLid.end()) {
      std::stringstream ss;
      ss << "Layer '" << id << "' not found";
      throw std::runtime_error(ss.str());
    }
    return it->second;
  }

  size_t getLidByGeomField(const std::string& field) {
    auto it = _geomFieldToLid.find(field);
    if (it == _geomFieldToLid.end()) {
      std::stringstream ss;
      ss << "Geom field '" << field << "' not found";
      throw std::runtime_error(ss.str());
    }
    if (it->second.size() == 0) {
      std::stringstream ss;
      ss << "Geom field '" << field << "' not found";
      throw std::runtime_error(ss.str());
    }
    return it->second[0];
  }

  std::pair<double, double> getValRange(size_t lid) const;

  std::chrono::time_point<std::chrono::system_clock> createdAt() const {
    return _createdAt;
  }

  bool ready() const {
    _m.lock();
    bool ready = _ready;
    _m.unlock();
    return ready;
  }

 private:
  std::shared_ptr<const GeomCache> _cache;
  RequestorConfig _rcfg;
  std::vector<LayerConfig> _layers;

  size_t _maxMemory;

  std::string prepQuery(std::string query, std::vector<std::string> columns,
                        std::string sortBy) const;
  std::string prepQueryRow(std::string query, uint64_t row) const;

  std::vector<std::pair<util::geo::FPoint, ROW_TYPE>> getDynamicPoints(
      const std::vector<IdMapping>& ids) const;

  static size_t uniqueCol(const std::string& col,
                          std::vector<std::string>* cols,
                          std::map<std::string, size_t>* idx) {
    auto it = idx->find(col);
    if (it != idx->end()) return it->second;

    cols->push_back(col);
    (*idx)[col] = cols->size() - 1;
    return cols->size() - 1;
  }

  // value of object oid of geom column gid, taken from value column vid
  double getValFor(size_t gid, size_t vid, OID_TYPE oid) const;

  std::string _sortColumn;

  mutable std::mutex _m;

  // per object set (gid)
  std::vector<std::vector<std::pair<GID_TYPE, ROW_TYPE>>> _objects;
  std::vector<std::vector<util::geo::FPoint,
                          util::no_init_allocator<util::geo::FPoint>>>
      _objectPoints;
  std::vector<std::vector<std::pair<util::geo::FPoint, ROW_TYPE>>>
      _dynamicPoints;
  std::vector<std::vector<std::pair<OID_TYPE, std::pair<size_t, size_t>>>>
      _clusterObjects;
  std::vector<size_t> _numObjects;

  // per vid
  std::vector<std::vector<float>> _vals;
  std::vector<double> _valsMax;
  std::vector<double> _valsMin;

  // per rid
  std::vector<std::vector<size_t>> _rasterMetas;

  std::vector<std::string> _geomColumns;

  // per gid, the index of its geom column in `_geomColumns` and whether each
  // of its geometries is kept only once
  std::vector<std::pair<size_t, bool>> _objectSets;
  std::vector<std::string> _valueColumns;
  std::vector<std::string> _rasterMetaColumns;
  std::map<std::string, size_t> _columnsMap;
  std::map<std::string, size_t> _layerIdToLid;

  // per (gid, vid)
  std::vector<std::pair<size_t, size_t>> _gridSets;

  // mapping in direction  lid -> gid, vid, rad, grid
  std::vector<size_t> _lidToObject;
  std::vector<size_t> _lidToValue;
  std::vector<size_t> _lidToRaster;
  std::vector<size_t> _lidToGrid;

  // mapping geomfield -> lid
  std::map<std::string, std::vector<size_t>> _geomFieldToLid;

  std::vector<petrimaps::Grid<OID_TYPE, float, float>> _pgrid;
  std::vector<petrimaps::Grid<OID_TYPE, float, float>> _lgrid;
  std::vector<petrimaps::Grid<OID_TYPE, float, float>> _agrid;
  std::vector<petrimaps::Grid<util::geo::Point<uint8_t>, float, float>> _lpgrid;

  bool _ready = false;

  std::chrono::time_point<std::chrono::system_clock> _createdAt;
};
}  // namespace petrimaps

#endif  // MAPUI_SERVER_REQUESTOR_H_
