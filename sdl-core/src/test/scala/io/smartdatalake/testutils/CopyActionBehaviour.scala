/*
 * Smart Data Lake Builder - Build your data lake the smart way.
 *
 * Copyright © 2019-2026 ELCA Informatique SA (<https://www.elca.ch>)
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
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package io.smartdatalake.testutils

import io.smartdatalake.app.TestMode
import io.smartdatalake.config.InstanceRegistry
import io.smartdatalake.config.exporter.ExportWriter.formatSchema
import io.smartdatalake.config.exporter.HadoopExportWriter
import io.smartdatalake.testutils.plainScala.ScalaTestUtil
import io.smartdatalake.testutils.plainScala.ScalaTestUtil.getCommonSubFeed
import io.smartdatalake.util.misc.SmartDataLakeLogger
import io.smartdatalake.workflow.action.CopyAction
import io.smartdatalake.workflow.action.generic.customlogic.CustomGenericDfTransformer
import io.smartdatalake.workflow.action.generic.transformer.ScalaClassGenericDfTransformer
import io.smartdatalake.workflow.connection.{Connection, EngineConnection}
import io.smartdatalake.workflow.dataframe.plainScala.ScalaSubFeed
import io.smartdatalake.workflow.dataframe.{DataFrameFunctions, GenericDataFrame}
import io.smartdatalake.workflow.dataobject.generic.{CanCreateDataFrame, CanWriteDataFrame, TableDataObject}
import io.smartdatalake.workflow.dataobject.DataObject
import io.smartdatalake.workflow.{ActionPipelineContext, DataFrameSubFeed, ExecutionPhase, InitSubFeed}
import org.apache.hadoop.fs.Path
import org.slf4j.Logger

import java.nio.file.Files

trait CopyActionBehaviour {
  this: SmartDataLakeLogger =>

  implicit private val implicitLogger: Logger = logger
  import io.smartdatalake.testutils.plainScala.ScalaTestUtil.registerDataObject

  def defaultEngineConnection: Connection with EngineConnection

  def testCopyActionOffline(
                              createSrcDataObject: ((String, InstanceRegistry) => DataObject with CanCreateDataFrame),
                              createTgtDataObject: ((String, Option[Seq[String]], InstanceRegistry) => DataObject with CanCreateDataFrame with CanWriteDataFrame)
                            ): DataFrameSubFeed = {

    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    implicit val contextInit: ActionPipelineContext = ScalaTestUtil.getDefaultActionPipelineContext
    instanceRegistry.register(defaultEngineConnection)

    // setup DataObjects
    val srcDO = registerDataObject(createSrcDataObject("src1", instanceRegistry))
    val tgtDO = registerDataObject(createTgtDataObject("tgt1", Some(Seq("lastname", "firstname")), instanceRegistry))
    val helper = DataFrameSubFeed.getCompanion(getCommonSubFeed(srcDO, tgtDO))
    import helper.implicits._

    // prepare schema export. Exported schemas are only read in a dry-run.
    val tempDir = Files.createTempDirectory(this.getClass.getSimpleName)
    val contextInitWithSchemaSource: ActionPipelineContext = contextInit.copy(
      appConfig = contextInit.appConfig.copy(test = Some(TestMode.DryRun)),
      globalConfig = contextInit.globalConfig.copy(dataObjectsSchemaSource = Some(tempDir.resolve("test1/schema").toString))
    )
    val l1 = Seq(("jonson", "rob", 5), ("doe", "bob", 3))
      .toDF("lastname", "firstname", "rating")
    val exporter = HadoopExportWriter(new Path(tempDir.resolve("test1/schema").toString))
    exporter.writeSchema(formatSchema(Some(l1.schema), None), srcDO.id, 1000L)

    // prepare & start load
    val customTransformerConfig = ScalaClassGenericDfTransformer(className = classOf[TestGenericDfTransformer].getName)
    val action1 = CopyAction("ca", srcDO.id, tgtDO.id, transformers = Seq(customTransformerConfig))
    val srcSubFeed = ScalaSubFeed(None, "src1", Seq())
    val tgtSubFeed = action1.init(Seq(srcSubFeed))(contextInitWithSchemaSource).head.asInstanceOf[DataFrameSubFeed]
    assert(tgtSubFeed.dataObjectId == tgtDO.id)

    tgtSubFeed
  }

  /**
   * Schema evolution with global.dataObjectsSchemaSource set, see issue #1203:
   * DAG src1 -> CopyAction -> tgt1 -> CopyAction with transformer -> tgt2. A column is added to src1 after its schema
   * was exported, and the transformer of the second Action needs it.
   * Exported schemas are meant for dry-runs on an environment without access to data. A normal run, or a dry-run
   * exporting schemas, must take the schema from the DataObject, otherwise the stale exported schema hides the new
   * column and the transformer fails in init phase.
   *
   * @param testMode test mode of the run: None for a normal run, or a dry-run test mode.
   * @return the init phase output SubFeed of the second Action.
   */
  def testCopyActionSchemaEvolutionWithSchemaSource(
      testMode: Option[TestMode.Value],
      createDataObject: ((String, InstanceRegistry) => DataObject with CanCreateDataFrame with CanWriteDataFrame)
  ): DataFrameSubFeed = {

    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    implicit val context: ActionPipelineContext = ScalaTestUtil.getDefaultActionPipelineContext
    instanceRegistry.register(defaultEngineConnection)
    val contextExec = context.copy(phase = ExecutionPhase.Exec)

    // setup DataObjects
    val srcDO = registerDataObject(createDataObject("src1", instanceRegistry))
    val tgt1DO = registerDataObject(createDataObject("tgt1", instanceRegistry))
    val tgt2DO = registerDataObject(createDataObject("tgt2", instanceRegistry))
    val helper = DataFrameSubFeed.getCompanion(getCommonSubFeed(srcDO, tgt1DO))
    import helper.implicits._

    // export the schemas of a first run, before the column "rating2" was added
    val tempDir = Files.createTempDirectory(this.getClass.getSimpleName)
    val schemaSource = tempDir.resolve("schema").toString
    val exporter = HadoopExportWriter(new Path(schemaSource))
    val dfOld = Seq(("jonson", "rob", 5)).toDF("lastname", "firstname", "rating")
    Seq(srcDO, tgt1DO).foreach(dataObject => exporter.writeSchema(formatSchema(Some(dfOld.schema), None), dataObject.id, 1000L))

    // the source now delivers the new column
    val dfSrc = Seq(("jonson", "rob", 5, 7)).toDF("lastname", "firstname", "rating", "rating2")
    srcDO.writeDataFrame(dfSrc, Seq(), isRecursiveInput = false, None)(contextExec)

    // init both Actions with the schema source set
    val contextInit = context.copy(
      appConfig = context.appConfig.copy(test = testMode),
      globalConfig = context.globalConfig.copy(dataObjectsSchemaSource = Some(schemaSource))
    )
    val action1 = CopyAction("ca1", srcDO.id, tgt1DO.id)
    val action2 = CopyAction("ca2", tgt1DO.id, tgt2DO.id,
      transformers = Seq(ScalaClassGenericDfTransformer(className = classOf[TestNewColumnGenericDfTransformer].getName)))
    instanceRegistry.register(Seq(action1, action2))
    val tgt1SubFeed = action1.init(Seq(InitSubFeed(srcDO.id, Seq())))(contextInit).head
    val tgt2SubFeed = action2.init(Seq(tgt1SubFeed))(contextInit).head.asInstanceOf[DataFrameSubFeed]
    assert(tgt2SubFeed.dataObjectId == tgt2DO.id)
    assert(tgt2SubFeed.schema.columns.contains("rating2"))

    tgt2SubFeed
  }
}


class TestGenericDfTransformer extends CustomGenericDfTransformer {
  override def transform(helper: DataFrameFunctions, options: Map[String, String], df: GenericDataFrame, dataObjectId: String): GenericDataFrame = {
    import helper._
    df.withColumn("rating", col("rating") + lit(1))
  }
}

class TestNewColumnGenericDfTransformer extends CustomGenericDfTransformer {
  override def transform(helper: DataFrameFunctions, options: Map[String, String], df: GenericDataFrame, dataObjectId: String): GenericDataFrame = {
    df.select("lastname", "rating2")
  }
}
