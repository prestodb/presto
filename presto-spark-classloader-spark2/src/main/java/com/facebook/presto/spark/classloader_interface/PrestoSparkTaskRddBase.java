/*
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
package com.facebook.presto.spark.classloader_interface;

import org.apache.spark.SparkContext;
import org.apache.spark.TaskContext;
import org.apache.spark.rdd.RDD;
import org.apache.spark.rdd.ZippedPartitionsBaseRDD;
import scala.collection.Seq;
import scala.reflect.ClassTag;

public abstract class PrestoSparkTaskRddBase<T>
        extends ZippedPartitionsBaseRDD<T>
{
    protected PrestoSparkTaskRddBase(SparkContext context, Seq<RDD<?>> parents, ClassTag<T> tag, boolean outputIndeterminate)
    {
        super(context, parents, false, tag);
        if (outputIndeterminate) {
            throw new IllegalArgumentException("Indeterminate task output requires Spark 3");
        }
    }

    protected boolean isOutputIndeterminate()
    {
        return false;
    }

    protected boolean isTaskRetry(TaskContext context)
    {
        return context.attemptNumber() > 0;
    }

    public static boolean supportsIndeterminateOutput()
    {
        return false;
    }
}
