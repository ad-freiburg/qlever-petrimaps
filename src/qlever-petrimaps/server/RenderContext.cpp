// Copyright 2026, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Patrick Brosi <brosi@informatik.uni-freiburg.de>

#include <algorithm>
#include <cmath>
#include <iostream>
#include <limits>
#include <map>
#include <vector>

// clang-format off
#include "3rdparty/heatmap.h"
#include "3rdparty/colorschemes/Blues.h"
#include "3rdparty/colorschemes/Greens.h"
#include "3rdparty/colorschemes/Greys.h"
#include "3rdparty/colorschemes/Oranges.h"
#include "3rdparty/colorschemes/Purples.h"
#include "3rdparty/colorschemes/RdGy.h"
#include "3rdparty/colorschemes/RdYlBu.h"
#include "3rdparty/colorschemes/RdYlGn.h"
#include "3rdparty/colorschemes/Reds.h"
#include "3rdparty/colorschemes/Spectral.h"
#include "3rdparty/colorschemes/YlOrRd.h"
#include "3rdparty/colorschemes/gray.h"
// clang-format on
#include "RenderContext.h"
#include "util/geo/Geo.h"

using petrimaps::MapStyle;
using petrimaps::RenderContext;

// _____________________________________________________________________________
RenderContext::RenderContext(int w, int h, double orx, double ory, double mercW,
                             double mercH, MapStyle style, ObjectStyle ostyle,
                             size_t numThreads)
    : _points(numThreads),
      _areaFillPoints(numThreads),
      _linePoints(numThreads),
      _weights(numThreads),
      _areaFillWeights(numThreads),
      _lineWeights(numThreads),
      _rasterDims(numThreads),
      _image(w * h * 4),
      _style(style),
      _ostyle(ostyle),
      _w(w),
      _h(h),
      _orx(orx),
      _ory(ory),
      _mercW(mercW),
      _mercH(mercH) {}

// _____________________________________________________________________________
size_t RenderContext::maxMem(int w, int h, MapStyle style, size_t numThreads) {
  // per thread and pixel: point and line weights and pixel indices
  size_t perPx = 2 * (sizeof(float) + sizeof(uint32_t));

  // area fill weights and pixel indices, not used for aster maps
  if (style != RASTER) perPx += sizeof(float) + sizeof(uint32_t);

  // raster dimensions, *only* used for raster maps
  if (style == RASTER) perPx += sizeof(std::pair<float, float>);

  return static_cast<size_t>(w) * h * (4 + numThreads * perPx);
}

// _____________________________________________________________________________
template <typename V, typename T>
V& RenderContext::buffered(std::vector<V>* buffers, size_t tid, T init) {
  // only resize them if needed to safe some mem...
  if ((*buffers)[tid].empty()) (*buffers)[tid].resize(_w * _h, init);
  return (*buffers)[tid];
}

// _____________________________________________________________________________
void RenderContext::drawFillPoint(size_t tid, int px, int py, double weight,
                                  int r) {
  if (_style != OBJECTS && _style != HEATMAP) return;
  auto& weights = buffered(&_areaFillWeights, tid, 0.0f);

  if (_style == OBJECTS) {
    // for the raw style, increase the size of the points a bit
    for (int x = px - r; x <= px + r; x++) {
      for (int y = py - r; y <= py + r; y++) {
        if (x >= 0 && y >= 0 && x < _w && y < _h) {
          if (weights[_w * y + x] == 0)
            _areaFillPoints[tid].push_back(_w * y + x);
          weights[_w * y + x] += weight;
        }
      }
    }
  } else if (_style == HEATMAP) {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      if (weights[_w * py + px] == 0)
        _areaFillPoints[tid].push_back(_w * py + px);
      weights[_w * py + px] += weight;
    }
  }
}
// _____________________________________________________________________________
//
void RenderContext::writeInteriorObjects(heatmap_t* hm) {
  size_t NUM_THREADS = _points.size();

  if (_style == OBJECTS) {
    auto fillStamp = heatmap_stamp_gen(0);
    for (size_t i = 0; i < NUM_THREADS; i++) {
      for (const auto& p : _areaFillPoints[i]) {
        size_t y = p / _w;
        size_t x = p - (y * _w);
        heatmap_add_weighted_point_with_stamp(
            hm, x, y, std::max(0.0f, std::min(1.0f, _areaFillWeights[i][p])),
            fillStamp);
      }
    }
    heatmap_stamp_free(fillStamp);
  }
}

// _____________________________________________________________________________
void RenderContext::drawLinePoint(size_t tid, int px, int py, double weight,
                                  double rasterW, double rasterH) {
  drawLinePoint(tid, px, py, weight, rasterW, rasterH,
                (_ostyle.lineWidth - 1) / 2.0);
}

// _____________________________________________________________________________
void RenderContext::drawLinePoint(size_t tid, int px, int py, double weight,
                                  double, double, double r) {
  if (r < 0) return;
  auto& weights = buffered(&_lineWeights, tid, 0.0f);

  if (_style == OBJECTS) {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      if (abs(ceil(r) - r) > 0.1) {
        if (px + 1 < _w && py + 1 < _h &&
            weights[_w * (py + 1) + px + 1] == 0) {
          _linePoints[tid].push_back(_w * (py + 1) + px + 1);
          weights[_w * (py + 1) + px + 1] = 1;
        }
        if (py + 1 < _h && weights[_w * (py + 1) + px] == 0) {
          _linePoints[tid].push_back(_w * (py + 1) + px);
          weights[_w * (py + 1) + px] = 1;
        }
      }
      if (weights[_w * py + px] == 0) {
        _linePoints[tid].push_back(_w * py + px);
        weights[_w * py + px] = 1;
      }
    }
  } else {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      if (weights[_w * py + px] == 0) _linePoints[tid].push_back(_w * py + px);
      weights[_w * py + px] += weight;
    }
  }
}

// _____________________________________________________________________________
void RenderContext::drawPoint(size_t tid, int px, int py, double weight,
                              double rasterW, double rasterH) {
  auto& weights = buffered(&_weights, tid, 0.0f);

  if (_style == RASTER) {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      buffered(&_rasterDims, tid, std::make_pair(1.0f, 1.0f))[_w * py + px] = {
          rasterW, rasterH};
      if (weights[_w * py + px] == 0) {
        _points[tid].push_back(_w * py + px);
        weights[_w * py + px] = weight;
      } else {
        // not entirely correct, but looks good on very low zoom levels
        // where many raster cells are rendered onto the same pixel
        weights[_w * py + px] = (weights[_w * py + px] + weight) / 2.0;
      }
    }
  } else if (_style == OBJECTS) {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      if (weights[_w * py + px] == 0) _points[tid].push_back(_w * py + px);
      weights[_w * py + px] = 1;
    }
  } else {
    if (px >= 0 && py >= 0 && px < _w && py < _h) {
      if (weights[_w * py + px] == 0) _points[tid].push_back(_w * py + px);
      weights[_w * py + px] += weight;
    }
  }
}

// _____________________________________________________________________________
void RenderContext::drawArea(size_t tid, const util::geo::DLine& line,
                             double val, bool border, bool inner) {
  if (_style == OBJECTS) val = 1;

  // polygon in pixelspace
  util::geo::IPolygon pxPoly;
  pxPoly.getOuter().reserve(line.size());
  int minY = std::numeric_limits<int>::max();
  int maxY = std::numeric_limits<int>::min();
  int minX = std::numeric_limits<int>::max();
  int maxX = std::numeric_limits<int>::min();

  for (const auto& p : line) {
    auto pix = mercToPx(p, _orx, _ory, _mercW, _mercH, _w, _h);
    if (pxPoly.getOuter().size() && pxPoly.getOuter().back() == pix) continue;
    pxPoly.getOuter().push_back(pix);
    minY = std::min(minY, pix.getY());
    maxY = std::max(maxY, pix.getY());
    minX = std::min(minX, pix.getX());
    maxX = std::max(maxX, pix.getX());
  }

  if (border) {
    drawDensePolyLine(tid, pxPoly.getOuter(),
                      std::max(0.5, (_ostyle.lineWidth * 1.0) / 4.0),
                      (_ostyle.lineWidth * 1.0) / 10.0, val);
  }

  if (line.size() < 3) return;

  // fill the interior

  // bounds
  minY = std::max(minY, 0);
  maxY = std::min(maxY, static_cast<int>(_h) - 1);
  minX = std::max(minX, 0);
  maxX = std::min(maxX, static_cast<int>(_w) - 1);

  auto fillPoints =
      fill(pxPoly, 1, util::geo::IBox({minX, minY}, {maxX, maxY}));

  for (const auto& o : fillPoints) {
    // negative fill value for inners to punch them out
    drawFillPoint(tid, o.getX(), o.getY(), inner ? -val : val, 0);
  }
}

// _____________________________________________________________________________
void RenderContext::drawLine(size_t tid, const util::geo::DLine& line,
                             double val) {
  util::geo::DLine pxLine;
  pxLine.reserve(line.size());
  for (const auto& p : line) {
    pxLine.push_back(mercToPxD(p, _orx, _ory, _mercW, _mercH, _w, _h));
  }

  drawDensePolyLine(tid, pxLine, 1, 0, val);
}

// _____________________________________________________________________________
template <typename T>
void RenderContext::drawDensePolyLine(size_t tid,
                                      const std::vector<util::geo::Point<T>>& l,
                                      double step, double mind, double val) {
  if (l.empty() || step <= 0) return;

  const util::geo::DBox tile({-1, -1}, {_w, _h});

  util::geo::Point<int> last;

  for (size_t i = 0; i < l.size(); i++) {
    util::geo::DPoint a(l[i ? i - 1 : 0].getX(), l[i ? i - 1 : 0].getY());
    util::geo::DPoint b(l[i].getX(), l[i].getY());

    if ((a.getX() < -1 && b.getX() < -1) || (a.getX() > _w && b.getX() > _w) ||
        (a.getY() < -1 && b.getY() < -1) || (a.getY() > _h && b.getY() > _h)) {
      continue;
    }

    const auto& vis =
        util::geo::intersection(util::geo::DLineSegment{a, b}, tile);
    if (vis.first.empty()) continue;

    double len = util::geo::dist(a, b);
    double from = util::geo::dist(a, vis.first);
    double to = util::geo::dist(a, vis.second);

    for (double k = std::max(1.0, std::ceil(from / step));; k++) {
      double d = std::min(k * step, len);
      if (d > to) break;

      double t = len > 0 ? d / len : 1;
      util::geo::Point<int> p(a.getX() + t * (b.getX() - a.getX()),
                              a.getY() + t * (b.getY() - a.getY()));

      if (last.empty() || util::geo::dist(p, last) >= mind) {
        drawLinePoint(tid, p.getX(), p.getY(), val, 1, 1);
        last = p;
      }

      if (d == len) break;
    }
  }
}

// _____________________________________________________________________________
void RenderContext::drawLineSegment(int x0, int y0, int x1, int y1, int w,
                                    int h) {
  // Bresenham
  int dx = abs(x1 - x0);
  int sx = x0 < x1 ? 1 : -1;
  int dy = -abs(y1 - y0);
  int sy = y0 < y1 ? 1 : -1;
  int error = dx + dy;

  while (true) {
    if (x0 >= 0 && y0 >= 0 && x0 < w && y0 < h) {
      size_t coord = y0 * w * 4 + x0 * 4;
      _image[coord] = 51;
      _image[coord + 1] = 136;
      _image[coord + 2] = 255;
      _image[coord + 3] = 150;
    }

    if (x0 == x1 && y0 == y1) break;

    if (2 * error >= dy) {
      if (x0 == x1) break;
      error += dy;
      x0 += sx;
    }
    if (2 * error <= dx) {
      if (y0 == y1) break;
      error += dx;
      y0 += sy;
    }
  }
}

// _____________________________________________________________________________
void RenderContext::writeHeatmap(heatmap_t* hm) {
  size_t NUM_THREADS = _points.size();

  if (_style == RASTER) {
    // first, aggregate possible stamp styles
    std::map<std::pair<float, float>, heatmap_stamp_t*> stamps;
    for (size_t i = 0; i < NUM_THREADS; i++) {
      for (const auto& p : _points[i]) {
        if (stamps.count(_rasterDims[i][p])) continue;
        if (_weights[i][p] == 0) continue;
        stamps[_rasterDims[i][p]] =
            rasterStamp(_rasterDims[i][p].first, _rasterDims[i][p].second);
      }
    }

    // now render per stamp style
    for (auto stamp : stamps) {
      for (size_t i = 0; i < NUM_THREADS; i++) {
        for (const auto& p : _points[i]) {
          size_t y = p / _w;
          size_t x = p - (y * _w);
          if (_weights[i][p] == 0) continue;
          if (_rasterDims[i][p] != stamp.first) continue;
          if (!stamp.second) continue;
          heatmap_add_weighted_point_with_stamp_no_aggreg(
              hm, x, y, _weights[i][p], stamp.second);
        }
      }
    }

    for (auto stamp : stamps) heatmap_stamp_free(stamp.second);
  } else if (_style == OBJECTS) {
    if ((_ostyle.lineWidth - 1.0) / 2.0 >= 0) {
      int r = (_ostyle.lineWidth - 1.0) / 2.0;

      auto stamp = heatmap_stamp_gen(r);
      for (size_t i = 0; i < NUM_THREADS; i++) {
        for (const auto& p : _linePoints[i]) {
          size_t y = p / _w;
          size_t x = p - (y * _w);
          heatmap_add_weighted_point_with_stamp(hm, x, y, 1, stamp);
        }
      }
      heatmap_stamp_free(stamp);

      // points
      stamp = heatmap_stamp_gen(_ostyle.pointRadius);
      for (size_t i = 0; i < NUM_THREADS; i++) {
        for (const auto& p : _points[i]) {
          size_t y = p / _w;
          size_t x = p - (y * _w);
          heatmap_add_weighted_point_with_stamp(hm, x, y, 1, stamp);
        }
      }
    }
  } else {
    // HEATMAP
    for (size_t i = 0; i < NUM_THREADS; i++) {
      for (const auto& p : _points[i]) {
        size_t y = p / _w;
        size_t x = p - (y * _w);
        if (_weights[i][p] > 0)
          heatmap_add_weighted_point(hm, x, y, _weights[i][p]);
      }
    }

    for (size_t i = 0; i < NUM_THREADS; i++) {
      for (const auto& p : _linePoints[i]) {
        size_t y = p / _w;
        size_t x = p - (y * _w);
        if (_lineWeights[i][p] > 0)
          heatmap_add_weighted_point(hm, x, y, _lineWeights[i][p]);
      }
    }

    auto fillStamp = heatmap_stamp_gen(1);
    for (size_t i = 0; i < NUM_THREADS; i++) {
      for (const auto& p : _areaFillPoints[i]) {
        size_t y = p / _w;
        size_t x = p - (y * _w);
        heatmap_add_weighted_point_with_stamp(
            hm, x, y, std::max(0.0f, _areaFillWeights[i][p]), fillStamp);
      }
    }
    heatmap_stamp_free(fillStamp);
  }
}

// _____________________________________________________________________________
heatmap_stamp_t* RenderContext::rasterStamp(double w, double h) const {
  double res = _mercH / _h;
  double screenW = _w;
  double screenH = _h;
  if (w < 0) w = 0;
  if (h < 0) h = 0;
  if (screenW < 0) screenW = 0;
  if (screenH < 0) screenH = 0;
  if (std::isnan(w)) w = 0;
  if (std::isnan(h)) h = 0;

  int width = std::min(screenW * 2, (ceil(w / res)));
  int height = std::min(screenH * 2, (ceil(h / res)));

  float* stamp = (float*)calloc(width * height, sizeof(float));
  if (!stamp) return 0;

  for (int x = 0; x < width; x++) {
    for (int y = 0; y < height; y++) {
      stamp[x * height + y] = 1.0;
    }
  }

  return heatmap_stamp_new_with(width, height, stamp);
}
