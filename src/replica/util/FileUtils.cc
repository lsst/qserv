/*
 * LSST Data Management System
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

// Class header
#include "replica/util/FileUtils.h"

// System headers
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <system_error>
#include <sys/stat.h>
#include <sys/types.h>
#include <pwd.h>
#include <unistd.h>

// Qserv headers
#include "replica/config/Config.h"
#include "replica/mysql/DatabaseMySQLUtils.h"
#include "util/String.h"

// LSST headers
#include "lsst/sphgeom/Chunker.h"

using namespace std;
using namespace lsst::qserv::replica;
namespace fs = std::filesystem;

namespace {

/// Standard file extension of the MyISAM (and derived) engine's table files for tables which
/// are not MySQL-partitioned tables.
vector<string> const extensions{"frm", "MYD", "MYI"};

/**
 * Evaluate if an input string corresponds to a valid file extension
 * @param str - the candidate string to be tested
 * @return 'true' if this is a valid file extension
 */
bool isValidExtention(string const& str) {
    return extensions.end() != find(extensions.begin(), extensions.end(), str) || str == "part";
}

/**
 * Evaluate if an input string corresponds to a valid partitioned table
 * or its variant.
 * @param str          - the candidate string to be tested
 * @param databaseInfo - database specification
 * @return 'true' if this is a valid table name
 */
bool isValidPartitionedTable(string const& str, DatabaseInfo const& databaseInfo) {
    for (auto&& table : databaseInfo.partitionedTables()) {
        if (str == table) return true;
        if (str == table + "FullOverlap") return true;
    }
    return false;
}

// The conservative limit for most file systems
size_t const maxFileNameLength = 255;

}  // namespace

namespace lsst::qserv::replica {

vector<string> FileUtils::partitionedFiles(DatabaseInfo const& databaseInfo, unsigned int chunk,
                                           string const& partitionPrefix, unsigned int const numStripes,
                                           unsigned int const numSubStripes) {
    vector<string> result;

    string const chunkSuffix = "_" + to_string(chunk);

    for (auto const& tableName : databaseInfo.partitionedTables()) {
        string const tableFsName = database::mysql::obj2fs(tableName);
        string const file = tableFsName + chunkSuffix;
        string const fileOverlap = tableFsName + "FullOverlap" + chunkSuffix;
        if (databaseInfo.findTable(tableName).persistSubChunks) {
            lsst::sphgeom::Chunker const chunker(numStripes, numSubStripes);
            vector<int> const subChunks = chunker.getAllSubChunks(chunk);
            result.push_back(file + ".frm");
            result.push_back(file + ".part");
            result.push_back(fileOverlap + ".frm");
            result.push_back(fileOverlap + ".part");
            for (auto const& subChunk : subChunks) {
                result.push_back(file + "#P#" + partitionPrefix + to_string(subChunk) + ".MYD");
                result.push_back(file + "#P#" + partitionPrefix + to_string(subChunk) + ".MYI");
                result.push_back(fileOverlap + "#P#" + partitionPrefix + to_string(subChunk) + ".MYD");
                result.push_back(fileOverlap + "#P#" + partitionPrefix + to_string(subChunk) + ".MYI");
            }
        } else {
            for (const string& ext : ::extensions) {
                result.push_back(file + "." + ext);
                result.push_back(fileOverlap + "." + ext);
            }
        }
    }
    return result;
}

vector<string> FileUtils::regularFiles(DatabaseInfo const& databaseInfo) {
    vector<string> result;
    for (auto&& table : databaseInfo.regularTables()) {
        string const file = database::mysql::obj2fs(table);
        for (const string& ext : ::extensions) {
            result.push_back(file + "." + ext);
        }
    }
    return result;
}

bool FileUtils::parsePartitionedFile(tuple<string, unsigned int, string>& parsed, string const& fileName,
                                     DatabaseInfo const& databaseInfo) {
    // Find the extension of the file and evaluate it if found
    string::size_type const posBeforeExention = fileName.find('.');
    if (posBeforeExention == string::npos) return false;  // not found

    string const extention = fileName.substr(posBeforeExention + 1);  // excluding '.'
    if (!::isValidExtention(extention)) return false;                 // unknown file extension

    // Find and parse the chunk number

    string::size_type const posBeforeChunk = fileName.rfind('_');
    if (posBeforeChunk == string::npos) return false;       // not found
    if (posBeforeChunk >= posBeforeExention) return false;  // no room for chunk

    unsigned int chunk;
    try {
        chunk = stoul(fileName.substr(posBeforeChunk + 1, posBeforeExention - posBeforeChunk - 1));
    } catch (invalid_argument const&) {
        return false;
    }

    // Find the table name and check if it's allowed for the specified database
    const string table = database::mysql::fs2obj(fileName.substr(0, posBeforeChunk));
    if (!::isValidPartitionedTable(table, databaseInfo)) return false;  // unknown table

    // Success
    parsed = make_tuple(table, chunk, extention);
    return true;
}

uint64_t FileUtils::compute_cs(string const& fileName, size_t recordSizeBytes) {
    if (fileName.empty()) {
        throw invalid_argument("FileUtils::" + string(__func__) + "  empty file name passed into the method");
    }
    if (not recordSizeBytes or (recordSizeBytes > MAX_RECORD_SIZE_BYTES)) {
        throw invalid_argument("FileUtils::" + string(__func__) + "  invalid record size " +
                               to_string(recordSizeBytes) + "passed into the method");
    }
    FILE* fp = fopen(fileName.c_str(), "rb");
    if (not fp) {
        throw runtime_error("FileUtils::" + string(__func__) + string("  file open error: ") +
                            strerror(errno) + string(", file: ") + fileName);
    }
    uint8_t* buf = new uint8_t[recordSizeBytes];

    uint64_t cs = 0;
    size_t num;
    while ((num = fread(buf, sizeof(uint8_t), recordSizeBytes, fp))) {
        for (uint8_t *ptr = buf, *end = buf + num; ptr != end; ++ptr) {
            cs += (uint64_t)(*ptr);
        }
    }
    if (ferror(fp)) {
        const string err = "FileUtils::" + string(__func__) + string("  file read error: ") +
                           strerror(errno) + string(", file: ") + fileName;
        fclose(fp);
        delete[] buf;
        throw runtime_error(err);
    }
    fclose(fp);
    delete[] buf;

    return cs;
}

string FileUtils::getEffectiveUser() { return string(getpwuid(geteuid())->pw_name); }

string FileUtils::createTemporaryFile(string const& baseDir, string const& filePrefix, string const& model,
                                      string const& fileSuffix, unsigned int maxRetries) {
    string const context = "FileUtils::" + string(__func__) + "  ";

    if (model.empty()) throw invalid_argument(context + "model can't be empty.");
    if (maxRetries < 1) throw invalid_argument(context + "maxRetries can't be less than 1.");

    string const pattern = filePrefix + model + fileSuffix;
    if (pattern.size() > maxFileNameLength) {
        throw range_error(context + "file name length " + to_string(pattern.size()) + " for the pattern '" +
                          pattern + "' exceeds a limit of " + to_string(maxFileNameLength) + " characters.");
    }

    unsigned int numRetriesLeft = maxRetries;
    while (numRetriesLeft-- > 0) {
        // Generate a unique file path
        string const uniqueFilePath = baseDir + (baseDir.empty() ? "" : "/") + filePrefix +
                                      util::String::translateModel(model) + fileSuffix;

        // Locate the file and make another retry if the file already exists.
        std::error_code ec;
        fs::file_status const stat = fs::status(uniqueFilePath, ec);
        if (stat.type() == fs::file_type::none) {
            throw runtime_error(context + "failed to check a status of the temporary file: '" +
                                uniqueFilePath + "', code: " + to_string(ec.value()) +
                                ", error: " + ec.message());
        }

        // Create the file if it doesn't exist. If it does then make another retry to generate
        // a unique file name.
        if (!fs::exists(stat)) {
            ofstream file(uniqueFilePath, ofstream::out);
            if (!file.is_open()) {
                throw runtime_error(context + "failed to create the temporary file: " + uniqueFilePath +
                                    ", error: '" + strerror(errno) + "', errno: " + to_string(errno) + ")");
            }
            file.close();
            return uniqueFilePath;
        }
    }
    throw runtime_error("exceeded the maximum number of retries: " + to_string(maxRetries) +
                        " to create a temporary file for pattern: '" + pattern + "'.");
}

void FileUtils::verifyFolders(string const& requestorContext, vector<string> const& folders,
                              bool createMissingFolders) {
    string const context = "FileUtils::" + string(__func__) + "(" + requestorContext + ") ";
    for (auto&& folder : folders) {
        if (folder.empty()) {
            throw invalid_argument(context + " the empty folder name found in the collection.");
        }
        fs::path const path(folder);
        if (!path.is_absolute()) {
            throw invalid_argument(context + " non-absolute path '" + folder + "' found in the collection.");
        }
        std::error_code ec;
        if (createMissingFolders) {
            if (fs::exists(path, ec)) {
                bool const isDirectory = fs::is_directory(path, ec);
                if (ec.value() != 0) {
                    throw runtime_error(context + " failed to check if the path '" + folder +
                                        "' is a directory, error: " + ec.message());
                }
                if (!isDirectory) {
                    throw runtime_error(context + " specified path '" + folder +
                                        "' is not a valid directory");
                }
            } else {
                if (!fs::create_directories(path, ec)) {
                    if (ec.value() != 0) {
                        throw runtime_error(context + " failed to create folder '" + folder +
                                            "' or its intermediate subfolders, error: " + ec.message());
                    }
                }
            }
        }

        // Create a temporary file to test write permissions set for the folder.
        // The file will get removed upon the completion of the test.
        try {
            string const tmpFileName = createTemporaryFile(folder, ".test-write-permissions-");
            fs::remove(fs::path(tmpFileName), ec);
        } catch (exception const& ex) {
            throw runtime_error(context + " failed to create the temporary file at folder '" + folder +
                                "' to test write permissions for the folder, ex: " + ex.what());
        }
    }
}

FileCsComputeEngine::FileCsComputeEngine(string const& fileName, size_t recordSizeBytes)
        : _fileName(fileName), _recordSizeBytes(recordSizeBytes), _fp(0), _buf(0), _bytes(0), _cs(0) {
    if (_fileName.empty()) {
        throw invalid_argument("FileCsComputeEngine:  empty file name");
    }
    if (not _recordSizeBytes or (_recordSizeBytes > FileUtils::MAX_RECORD_SIZE_BYTES)) {
        throw invalid_argument("FileCsComputeEngine:  invalid record size " + to_string(_recordSizeBytes));
    }
    _fp = fopen(_fileName.c_str(), "rb");
    if (not _fp) {
        throw runtime_error(string("FileCsComputeEngine:  file open error: ") + strerror(errno) +
                            string(", file: ") + _fileName);
    }
    _buf = new uint8_t[_recordSizeBytes];
}

FileCsComputeEngine::~FileCsComputeEngine() {
    if (_fp) fclose(_fp);
    if (_buf) delete[] _buf;
}

bool FileCsComputeEngine::execute() {
    if (not _fp) {
        throw logic_error("FileCsComputeEngine::" + string(__func__) + "  file is already closed");
    }
    size_t const num = fread(_buf, sizeof(uint8_t), _recordSizeBytes, _fp);
    if (num) {
        _bytes += num;
        for (uint8_t *ptr = _buf, *end = _buf + num; ptr != end; ++ptr) {
            _cs += (uint64_t)(*ptr);
        }
        return false;
    }

    // I/O error?
    if (ferror(_fp)) {
        string const err = string("FileCsComputeEngine::") + string(__func__) + string(" file read error: ") +
                           strerror(errno) + string(", file: ") + _fileName;

        fclose(_fp);
        _fp = nullptr;

        delete[] _buf;
        _buf = nullptr;

        throw runtime_error(err);
    }

    // EOF
    fclose(_fp);
    _fp = nullptr;

    delete[] _buf;
    _buf = nullptr;

    return true;
}

MultiFileCsComputeEngine::MultiFileCsComputeEngine(vector<string> const& fileNames, size_t recordSizeBytes)
        : _fileNames(fileNames), _recordSizeBytes(recordSizeBytes) {
    if (not recordSizeBytes or (_recordSizeBytes > FileUtils::MAX_RECORD_SIZE_BYTES)) {
        throw invalid_argument("MultiFileCsComputeEngine:  invalid record size " +
                               to_string(_recordSizeBytes));
    }

    // This will be the very first file (if any) to be processed
    _currentFileItr = _fileNames.begin();

    // Open the very first file to be read if the input collection is not empty
    if (_currentFileItr != _fileNames.end()) {
        _processed[*_currentFileItr].reset(new FileCsComputeEngine(*_currentFileItr, _recordSizeBytes));
    }
}

bool MultiFileCsComputeEngine::processed(string const& fileName) const {
    if (_fileNames.end() == find(_fileNames.begin(), _fileNames.end(), fileName)) {
        throw invalid_argument("MultiFileCsComputeEngine::" + string(__func__) +
                               " unknown file: " + fileName);
    }
    return _processed.count(fileName);
}

size_t MultiFileCsComputeEngine::bytes(string const& fileName) const {
    if (not processed(fileName)) {
        throw logic_error("MultiFileCsComputeEngine::" + string(__func__) +
                          "  the file hasn't been processed: " + fileName);
    }
    return _processed.at(fileName)->bytes();
}

uint64_t MultiFileCsComputeEngine::cs(string const& fileName) const {
    if (not processed(fileName)) {
        throw logic_error("MultiFileCsComputeEngine::" + string(__func__) +
                          "  the file hasn't been processed: " + fileName);
    }
    return _processed.at(fileName)->cs();
}

bool MultiFileCsComputeEngine::execute() {
    // All files have been processed
    if (_fileNames.end() == _currentFileItr) return true;

    // Process possible EOF of the current or any subsequent files
    // while there is any data or until running out of files.
    while (_processed[*_currentFileItr]->execute()) {
        // Move to the next file if any. If no more files then finish.
        ++_currentFileItr;
        if (_fileNames.end() == _currentFileItr) return true;

        // Open that file and expect it to be read at the next iteration
        // of this loop
        _processed[*_currentFileItr].reset(new FileCsComputeEngine(*_currentFileItr, _recordSizeBytes));
    }
    return false;
}

time_t getMTime(string const& fileName) {
    if (fileName.empty()) {
        throw invalid_argument("FileUtils::" + string(__func__) + "  empty file name passed into the method");
    }
    struct stat sb;
    if (lstat(fileName.c_str(), &sb) == -1) {
        throw runtime_error("FileUtils::" + string(__func__) + "  failed to access the file: " + fileName +
                            ", error: '" + strerror(errno) + "', errno: " + to_string(errno) + ")");
    }
    return sb.st_mtime;
}

void setMTime(string const& fileName, time_t mtime) {
    if (fileName.empty()) {
        throw invalid_argument("FileUtils::" + string(__func__) + "  empty file name passed into the method");
    }
    struct stat sb;
    if (lstat(fileName.c_str(), &sb) == -1) {
        throw runtime_error("FileUtils::" + string(__func__) + "  failed to access the file: " + fileName +
                            ", error: '" + strerror(errno) + "', errno: " + to_string(errno) + ")");
    }
    struct timespec times[2];
    times[0] = sb.st_atim;  // keep the access time unchanged
    times[1].tv_sec = mtime;
    times[1].tv_nsec = 0;
    if (utimensat(AT_FDCWD, fileName.c_str(), times, 0) == -1) {
        throw runtime_error("FileUtils::" + string(__func__) +
                            "  failed to set mtime for the file: " + fileName + ", error: '" +
                            strerror(errno) + "', errno: " + to_string(errno) + ")");
    }
}

}  // namespace lsst::qserv::replica
