// -*- LSST-C++ -*-
/*
 * LSST Data Management System
 * Copyright 2013-2015 AURA/LSST.
 *
 * This product includes software developed by the
 * LSST Project (http://www.lsst.org/).
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the LSST License Statement and
 * the GNU General Public License along with this program.  If not,
 * see <http://www.lsstcorp.org/LegalNotices/>.
 */

/**
 * @file
 *
 * @brief Implementation of helpers for ChunkSpec
 *
 * @author Daniel L. Wang, SLAC
 */

#include "qproc/ChunkSpec.h"

// System headers
#include <algorithm>
#include <cassert>
#include <iterator>
#include <stdexcept>

// Qserv headers
#include "util/Bug.h"
#include "util/IterableFormatter.h"

namespace lsst::qserv::qproc {

std::ostream& operator<<(std::ostream& os, ChunkSpec const& c) {
    os << "ChunkSpec("
       << "chunkId=" << c.chunkId << ", "
       << "subChunks=" << util::printable(c.subChunks);
    os << ")";
    return os;
}

/// ChunkSpecVector intersection.
/// Computes ChunkSpecVector intersection, overwriting dest with the result.
///
/// precondition: Elements in ChunkSpecVector should be sorted and minimized in
/// the sense that there should be only one element for a particular
/// chunkId. i.e., for all ChunkSpec A element, there is no ChunkSpec B element
/// in the same vector where A.chunkId == B.chunkId.
void intersectSorted(ChunkSpecVector& dest, ChunkSpecVector const& a) {
    ChunkSpecVector result;
    auto ai = a.begin();
    for (auto const& d : dest) {
        // Both are sorted by chunkId, so each search starts where the last one stopped.
        ai = std::ranges::lower_bound(ai, a.end(), d.chunkId, {}, &ChunkSpec::chunkId);
        if (ai == a.end()) break;  // nothing left to check against; we're done.
        if (ai->chunkId != d.chunkId || d.chunkId == ChunkSpec::CHUNKID_INVALID) continue;
        ChunkSpec cs = d;
        // On a match, perform the intersection.
        cs.restrict(*ai);
        if (cs.chunkId == ChunkSpec::CHUNKID_INVALID) continue;
        result.push_back(std::move(cs));
    }
    dest = std::move(result);
}

ChunkSpecVector intersect(ChunkSpecVector const& a, ChunkSpecVector const& b) {
    ChunkSpecVector asort(a);
    ChunkSpecVector bsort(b);
    normalize(asort);
    normalize(bsort);
    intersectSorted(asort, bsort);
    return asort;
}

/// Merge and eliminate duplicates.
void normalize(ChunkSpecVector& specs) {
    // An in-place algorithm is possible, but slightly more difficult to
    // understand and debug.
    ChunkSpecVector output;
    std::sort(specs.begin(), specs.end());
    // Merge duplicate chunkId entries.
    for (ChunkSpecVector::iterator i = specs.begin(), e = specs.end(); i != e;) {  // Increment according to j
        i->normalize();
        ChunkSpecVector::iterator j;
        for (j = i + 1; (j != e) && i->chunkId == j->chunkId; ++j) {
            j->normalize();
            // Same chunkId, then merge and mark.
            i->mergeUnion(*j);
        }
        output.push_back(*i);
        i = j;
    }
    specs.swap(output);
}

////////////////////////////////////////////////////////////////////////
// ChunkSpec
////////////////////////////////////////////////////////////////////////
void ChunkSpec::restrict(ChunkSpec const& rhs) {
    if (chunkId == CHUNKID_INVALID || rhs.chunkId == CHUNKID_INVALID) {
        chunkId = CHUNKID_INVALID;
        subChunks.clear();
        return;
    }
    if (chunkId != rhs.chunkId) {
        throw util::Bug(ERR_LOC, "ChunkSpec::restrict with different chunkId");
    }
    // empty = unrestricted
    if (rhs.subChunks.empty()) return;
    if (subChunks.empty()) {
        subChunks = rhs.subChunks;
        return;
    }
    Int32Vector output;
    std::ranges::set_intersection(subChunks, rhs.subChunks, std::back_inserter(output));
    subChunks = std::move(output);
    if (subChunks.empty()) chunkId = CHUNKID_INVALID;
}

void ChunkSpec::mergeUnion(ChunkSpec const& rhs) {
    if (chunkId != rhs.chunkId) {
        throw util::Bug(ERR_LOC, "ChunkSpec::merge with different chunkId");
    }
    // empty = unrestricted
    if (subChunks.empty() || rhs.subChunks.empty()) {
        subChunks.clear();
        return;
    }
    Int32Vector output;
    std::ranges::set_union(subChunks, rhs.subChunks, std::back_inserter(output));
    subChunks = std::move(output);
}

void ChunkSpec::normalize() {
    std::sort(subChunks.begin(), subChunks.end());
    subChunks.erase(std::unique(subChunks.begin(), subChunks.end()), subChunks.end());
}

bool ChunkSpec::operator<(ChunkSpec const& rhs) const {
    typedef std::vector<int32_t>::const_iterator VecIter;

    if (chunkId < rhs.chunkId)
        return true;
    else if (chunkId > rhs.chunkId)
        return false;
    else {
        // Ideally, we would use std::mismatch(f1,l1,f2,l2), but that algo is
        // unavailable until c++14
        if (subChunks.size() != rhs.subChunks.size()) {
            return subChunks.size() < rhs.subChunks.size();
        }
        std::pair<VecIter, VecIter> mism =
                std::mismatch(subChunks.begin(), subChunks.end(), rhs.subChunks.begin());
        if (mism.first == subChunks.end()) {
            return mism.second != rhs.subChunks.end();
        } else if (mism.second == rhs.subChunks.end()) {
            return false;
        } else {  // both are valid;
            return ((*mism.first) < (*mism.second));
        }
    }
}

bool ChunkSpec::operator==(ChunkSpec const& rhs) const {
    if (chunkId != rhs.chunkId) return false;
    return subChunks == rhs.subChunks;
}

ChunkSpec ChunkSpec::makeFake(int chunkId, bool withSubChunks) {
    ChunkSpec cs;
    cs.chunkId = chunkId;
    assert(chunkId < 1000000);
    if (withSubChunks) {
        int base = 1000 * chunkId;
        cs.subChunks.push_back(base);
        cs.subChunks.push_back(base + 10);
        cs.subChunks.push_back(base + 20);
    }
    return cs;
}

}  // namespace lsst::qserv::qproc
