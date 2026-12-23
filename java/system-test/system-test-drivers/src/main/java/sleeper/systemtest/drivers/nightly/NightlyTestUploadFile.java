/*
 * Copyright 2022-2026 Crown Copyright
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package sleeper.systemtest.drivers.nightly;

import java.nio.file.Path;
import java.util.Objects;

public class NightlyTestUploadFile {

    private final Path file;
    private final String s3Key;
    private final boolean inUploadDir;

    private NightlyTestUploadFile(Path file, String s3Prefix, boolean inUploadDir) {
        this.file = file;
        this.s3Key = s3Prefix + file.getFileName();
        this.inUploadDir = inUploadDir;
    }

    public static NightlyTestUploadFile fileInUploadDir(Path file) {
        return new NightlyTestUploadFile(file, "", true);
    }

    public static NightlyTestUploadFile fileInS3RelativeDir(String s3RelativeDir, Path file) {
        return new NightlyTestUploadFile(file, s3RelativeDir + "/", true);
    }

    /**
     * Creates a file to upload to the root of the results bucket, rather than the folder for this run. This is for
     * files that are updated with each run.
     *
     * @param  file the file
     * @return      the file to upload
     */
    public static NightlyTestUploadFile fileInBucketRoot(Path file) {
        return new NightlyTestUploadFile(file, "", false);
    }

    public Path getFile() {
        return file;
    }

    /**
     * Retrieves the key to upload this file to in the results bucket.
     *
     * @param  uploadDir the folder for this run in the results bucket
     * @return           the S3 key
     */
    public String getS3Key(String uploadDir) {
        if (inUploadDir) {
            return uploadDir + "/" + s3Key;
        } else {
            return s3Key;
        }
    }

    @Override
    public String toString() {
        return (inUploadDir ? "" : "bucket root ") + s3Key + " from " + file;
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) {
            return true;
        }
        if (object == null || getClass() != object.getClass()) {
            return false;
        }
        NightlyTestUploadFile that = (NightlyTestUploadFile) object;
        return inUploadDir == that.inUploadDir && Objects.equals(file, that.file) && Objects.equals(s3Key, that.s3Key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(file, s3Key, inUploadDir);
    }
}
