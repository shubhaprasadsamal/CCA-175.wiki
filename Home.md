
**Practice Test - 1:**



            1)Sqoop import from account table only with only filter city = Dallas.
Ans:

sqoop import \

--connect jdbc:mysql://gateway/problem1 \

--username root \

--password root \

--table account \

--where "city='Dallas' " \

--as-textfile \

--fields-terminated-by '\t' \

--target-dir /user/p1/solution \

-m 1 (--num-mappers 1)


##Different filter conditions with --where clause

sqoop import --connect jdbc:mysql://quickstart:3306/retail_db --username=retail_dba

--password=root --table orders --target-dir /user/root/sqoopOutputs/order_comp_closed --where "order_status='CLOSED' OR order_status='COMPLETE'" --fields-terminated-by ‘|’ -m 1 (--num-mappers 1)


##Different filter conditions with --query clause

sqoop import --connect jdbc:mysql://quickstart/retail_db --username root --password root --query "SELECT order_id, order_date, order_status from orders where order_status in ('COMPLETE', 'CLOSED') and \$CONDITIONS" --target-dir user/root/for_export --split-by order_id --fields-terminated-by '|' -m 1 (--num-mappers 1)


Note: For sqoop import chose 1 mapper unless it’s specified (to avoid split-by), for sqoop export use 12 mapper to get high performance.



      2)  Sqoop export 25 million records. data was tab delimited in hdfs

        Ans: 

sqoop export --connect jdbc:mysql://quickstart/retail_export --username root --password root --table for_export --export-dir user/root/for_export --input-fields-terminated-by "\t" -m 12 (--num-mappers 12)


Note: Check for input file delimiter manually using hadoop fs -cat command.






      3)   Hive metastore table is given. Problem3 is the database and billing is the table name. Get the records from billing table where charges > 10. billing table in hive metastore need to read and charge>10 and save output as parquet file gzip compression.


Ans:        sqlContext.setConf(“spark.sql.parquet.compression.codec”,”gzip”)

        sqlContext.getConf(“spark.sql.parquet.compression.codec”) //Verify compression only in scala

result = sqlContext.sql("select * from problem3.billing where charge>10")      

result.write.parquet(“filePath”)    

     

4(1). Customer data in avro needs to print first name, last name and state.

        customers = sqlContext.read.format(“com.databricks.spark.avro”).load(“/user/root/customers”)


customers.registerTempTable('customersDF')


customersByState = sqlContext.sql('select fname, lname, state from customersDF')

customersByState.rdd.coalesce(1).map(lambda x: "/t".join(map(str,x))).saveAsTextFile('sameera/problem4')



4(2) count customers in each city and state, group by city, state. output in text formate tab delimited.

        

Ans: 


if the given Customers File is AVRO


customers = sqlContext.read.avro('retail_db_avro/customers')

or

customers = sqlContext.read.format(“com.databricks.spark.avro”).load(“/user/root/customers”)


customers.registerTempTable('customersDF')


customersByCityState = sqlContext.sql('select count(*) as customer_count, customer_city, customer_state from customersDF group by customer_city, customer_state')

customersByCityState.rdd.coalesce(1).map(lambda x: "/t".join(map(str,x))).saveAsTextFile('sameera/problem4')


4(3). count customers in each city and state, group by city, state. output in text formate tab delimited


if the given Customers File is Text


Step-0: customers = sc.textFile("/user/root/question_4")

Step-1: from pyspark.sql import Row

Step-2: Customers = Row('customer_id','customer_fname','customer_lname','customer_email','customer_password','customer_street','customer_city','customer_state','customer_zipcode')

Step-3: customerWithSchema = customers.map(lambda c: c.split("\t")).map(lambda c: Customers(*c))

OR

Step-3: customerWithSchema2 = customers.map(lambda c: c.split("\t")).map(lambda c: Customers(c[0],c[1],c[2],c[3],c[4],c[5],c[6],c[7]))


Step-4: custDF = sqlContext.createDataFrame(customerWithSchema)

Step-5: custDF.registerTempTable("customerTable")

Step-6: resDF = sqlContext.sql("select count(*) count, customer_city, customer_state from customerTable group by customer_city, customer_state")


Step-7: resDF.rdd.map(lambda x: "\t".join(map(str,x))).saveAsTextFile("/user/root/question_4/textFileTab")



   5(1) json source and save it in avro format with snappy with same schema, used avro tools to verify the codec and schema

Ans:

customers_json = sqlContext.read.json('data-master/data-master/retail_db_json/customers')

sqlContext.setConf('spark.sql.avro.compression.codec', 'snappy')

customers_json.write.format(“com.databricks.spark.avro”).save(“/user/root/avroFile”)

verify output:   hadoop fs -copyToLocal <source> <destination>


avro-tools getmeta <destination_avro_file_at_local>



5(2) Json to Parquet customers Data

customers_json = sqlContext.sql('data-master/data-master/retail_db_json/customers')

sqlContext.setConf('spark.sql.parquet.compression.codec', 'snappy')

customers_json.write.parquet('customers_from_json_parquet_snappy')


5(3) Avro to parquet format customer Data


Start pyspark with only ‘pyspark’ or ‘pyspark --master yarn’

avroContentDF = sqlContext.read.format(“com.databricks.spark.avro”).load(“/user/root/avroFile”)


####### Apply compression if necessary, Ex: snappy #####

#  sqlContext.setConf("spark.sql.parquet.compression.codec","snappy")

avroContentDF.write.parquet(“filePath”)


######## Verify output  #######

hadoop parquet.tools.Main meta /user/root/exam/question_6/newJsonAvroPy/AnsParquet/part-r-00000-a3df5869-87e1-4b2e-93d5-16d6373caebf.snappy.parquet

OR  hadoop fs -cat filename.parquet | head






   6). customer first name, last name sort with last name name and leave first name without sorting. save in text format fname space lname. (Verify lname, fname order while writing)

        Ans:



#Read text file.

customers = sc.textFile("/user/root/exam/question_6/customers")


#Convert to DF from RDD. Make sure provide List to toDF() arguments (Use square brackets to make list)

customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[1], x[2])).toDF(["fname","lname"])


#Convert to register temp table.

customerDF.registerTempTable("customersTable")


#Produce required output: fname tab space lname.

fullfullNameSortByLnameDF = sqlContext.sql("select concat(fname,' ',lname) as FullName from customersTable order by lname")


#use rdd.map and join to convert into rdd and it’ll remove brackets.

result = fullNameSortByLnameDF.rdd.map( lambda x: "".join(map(str,x)))


#Save the results.

result.saveAsTextFile("/user/root/exam/question_6/customers/problem6_Output")



    7) billing and customer in hdfs , both tab delimited, fins customer owed amount for single billing transaction. save fname space lname tab amount in text format

   Ans:

Note: Changed the select fields only as per available data in vm . Logic is same. Do not get confused.

        Customer and orders table.

customers  = sc.textFile("/user/root/exam/question_6/customers")

billing = sc.textFile("/user/root/exam/question_7/input")        


billingDF = billings.map(lambda x: x.split("\t")).map(lambda x: (x[2], x[3])).toDF(["customer_id","status"])


customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[0], x[1], x[2], x[8])).toDF(["customer_id","fname","lname","amount"])


customerDF.registerTempTable("custTable")

billingDF.registerTempTable("billingTable")



result  = sqlContext.sql("select concat(fname,' ',lname) as Full_Name, amount, status from custTable  inner join  billingTable on custTable.customer_id = billingTable.customer_id where amount is not null")


result.rdd.map(lambda x: "\t".join(map(str,x))).saveAsTextFile("/user/root/question_7/Output")



    8) customers in hdfs , filter for state = TX and save as parquet uncompressed format

    Ans:

        customers  = sc.textFile("/user/root/exam/question_6/customers")

        customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[1],x[2],x[7])).toDF(["fname","lname","state"])


         customerDF.registerTempTable("customerTable")


result = sqlContext.sql("select fname, lname from customerTable where state == 'TX'")


sqlContext.setConf(“spark.sql.parquet.compression.codec”,”uncompressed”)


result.write.parquet(“"/user/root/exam/question_8/outputParquet"”)        


## Optional : to save as text ##

result.rdd.map(lambda x: "\t".join(map(str,x))).saveAsTextFile("/user/root/exam/question_8/output")



      9). Out of 20 columns in employee table which is in hdfs in text file format with tab delimiter need to output first 7 columns which has id, fname, lname and address details with pipe as delimiter and text file format

    Ans:

        ##Read the file##

        employees  = sc.textFile("/user/root/exam/question_6/customers")


## Get the required first 7 columns: 0 to 6 ##

resultRDD = employees.map(lambda x: x.split("\t")).map(lambda x: (x[0],x[1],x[2],x[3],x[4],x[5],x[6]))


        ## Save as text file ##

resultRDD.map(lambda x: "|".join(map(str,x))).saveAsTextFile("/user/root/exam/question_9/Output")







**Practice Test - 2:**


1) sqoop import with only few columns

Sqoop import from account table only with selected columns.


sqoop import \

--connect jdbc:mysql://gateway/problem1 \

--username root \

--password root \

--table account \

--columns id,sensor_version,sensor_temperature \

--as-textfile \

--fields-terminated-by '\t' \

--target-dir /user/p1/solution \

--num-mappers 1


If they asked to filtered data with simple condition use where clause instead of query clause like below.

 --where "sensor_temperature > 35" or --where "status like 'COMPLETE' "


2) sqoop export with tab delimited data ..export to mysql provided table

        Sqoop export 25 million records. data was tab delimited in hdfs


        sqoop export --connect jdbc:mysql://quickstart/retail_export --username root --password root --table for_export --export-dir user/root/for_export --input-fields-terminated-by "\t" -m 12


3).1select data where charge > 10$. Save as parquet gzip format

Hive metastore table is given. Problem3 is the database and billing is the table name. Get the records from billing table where charges > 10. billing table in hive metastore need to read and charge>10 and save output as parquet file gzip compression.

pySpark:

sqlContext.setConf(“spark.sql.parquet.compression.codec”,”gzip”)

result = sqlContext.sql("select * from problem3.billing where charge>10")      

result.write.parquet(“filePath”)         


scala:

        sqlContext.setConf(“spark.sql.parquet.compression.codec”,”gzip”)

val result = sqlContext.sql("select * from problem3.billing where charge>10")      

result.write.parquet(“filePath”)






3).2  saving a text file into parquet snappy format under a meta table in a particular database

In scala:

Hive> Create dbName ;


var t = sc.textFile(“path/file.text”)

var tDF = t.map(x=>x.split(“,”).(x=>x(0).toInt,x(1) ).toDF(“column_name1”, “column_name2”)


SqlContext.setConf(“spark.sql.parquet.compression.codec”,”snappy”)


Sqlcontext.sql(“use dbName”)


tDF.write.format(“parquet”).saveAsTable(“orderdetails”)

        


4) Given data in tab format, 8 columns total. get the first name, last name, state only. Save it as parquet snappy format.


Customer data in text tab delim, needs to print first name, last name and state and save as parquet with snappy.

pyspark:

        customers = sc.textFile(“input_Files”)

customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[1], x[2], x[7])).toDF(["fname","lname", “state”])


customerDF.registerTempTable('customers')

customersRes = sqlContext.sql('select fname, lname, state from customers')

sqlContext.setConf(“spark.sql.parquet.compression.codec”,”snappy”)

customersRes.write.parquet(“filePath”)


In scala:

val customers = sc.textFile("/user/root/Problem_4/EmployeeName.txt")


val customerDF = customers.map(x => x.split(",")).map(x => (x(1),x(2),x(7))).toDF("fname","lname", “state”)


customerDF.registerTempTable(“customers”)


val customersRes = sqlContext.sql('select fname, lname, state from customers')

sqlContext.setConf(“spark.sql.parquet.compression.codec”,”snappy”)

customersRes.write.parquet(“filePath”)


Note: check the compression type of output file using hadoop fs -ls filepath. If the compression is incorrect then open new terminal and execute the code again.


5) Provided almost similar data as previous.. except they change street column to address columns. Select count of customers based on each city and state.. save as text tab delimiter.

        In scala:

val emp = sc.textFile("/user/root/Problem_5/EmployeeName.txt")


val empDF = empNew.map(x => x.split(",")).map(x => (x(1),x(2))).toDF(“city”,”state”)


empDF.registerTempTable(“employees”)


emloyeesByCityState = sqlContext.sql(“select city, state, count(*) from employees group by city,state”)


val res = emloyeesByCityState.rdd.map(x => x.mkString("\t"))


res.saveAsTextFile("/user/root/Problem_5/output")






6) String Manipulation, they provided many columns comma delimiter text format . Just want output as fname, lname, column name as “alias “ concatenation first character of fname and lname.

Ex: Meghal Gandhi MGandhi.

Save as parquet gzip format..

pyspark:

customers = sc.textFile(“input_Files”)


customerDF = customers.map(lambda x: x.split(",")).map(lambda x: (x[1], x[2])).toDF(["fname","lname"])


res = sqlContext.sql(“select fname, lname, concat(substring(fname,1,1), lname) as alias from customers”)


sqlContext.setConf(“spark.sql.parquet.compression.codec”,”gzip”)


res.write.parquet(“outputFilePath”)


In scala:

val customers = sc.textFile(“input_Files”)


val customerDF = customers.map(x => x.split(",")).map(x => (x(1),x(2))).toDF(“fname”,”lname”)


val res = sqlContext.sql(“select fname, lname, concat(substring(fname,1,1), lname) as alias from customers”)


sqlContext.setConf(“spark.sql.parquet.compression.codec”,”gzip”)


res.write.parquet(“outputFilePath”)



7) Famous billing customers question.


billing and customer in hdfs , both tab delimited, fins customer owed amount for single billing transaction. save fname space lname tab amount in text format

           Ans:

Note: Changed the select fields only as per available data in vm . Logic is same. Do not get confused.

        pySpark:

#Customer and orders table.

customers  = sc.textFile("/user/root/exam/question_7/customers")

billing = sc.textFile("/user/root/exam/question_7/input")        


billingDF = billings.map(lambda x: x.split("\t")).map(lambda x: (x[2], x[3])).toDF(["customer_id","status"])


customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[0], x[1], x[2], x[8])).toDF(["customer_id","fname","lname","amount"])


customerDF.registerTempTable("custTable")

billingDF.registerTempTable("billingTable")


result  = sqlContext.sql("select concat(fname,' ',lname) as Full_Name, amount, status from custTable  inner join  billingTable on custTable.customer_id = billingTable.customer_id where amount is not null")


result.rdd.map(lambda x: "\t".join(map(str,x))).saveAsTextFile("/user/root/question_7/Output")



In scala:


#Customer and orders table.

val customers  = sc.textFile("/user/root/exam/question_7/customers")

val billing = sc.textFile("/user/root/exam/question_7/input")        


val billingDF = billings.map(x => x.split("\t")).map(x => ( x(2),x(3) )).toDF("customer_id","status")


val customerDF = customers.map(x => x.split("\t")).map(x => (x(0),x(1),x(2),x(8) )).toDF("customer_id","fname","lname","amount")


customerDF.registerTempTable("custTable")

billingDF.registerTempTable("billingTable")


val result  = sqlContext.sql("select concat(fname,' ',lname) as Full_Name, amount, status from custTable  inner join  billingTable on custTable.customer_id = billingTable.customer_id where amount is not null")


result.rdd.map(x => x.mkString(“\t”)).saveAsTextFile("/user/root/question_7/Output")






8) Parquet sensor data has given . Find the avg temperature based on phone model. save as comma delim text format


pySpark:

sensorData = sqlContext.read.parquet(“inputData”)


sensorData.registerTempTable(“sensorTable”)


res = sqlContext.sql(“select phone_model, avg(temperature) from sensorTable group by phone_model”)


res.rdd.map(lambda x: ",".join(map(str,x))).saveAsTextFile("/user/root/question_8/Output")


In Scala:


val sensorData = sqlContext.read.parquet(“inputData”)


sensorData.registerTempTable(“sensorTable”)


val res = sqlContext.sql(“select phone_model, avg(temperature) from sensorTable group by phone_model”)


res.rdd.map(x => x.mkString(“,”)).saveAsTextFile("/user/root/question_8/Output")




9) Employee birthday anniversary report. Provided data in text with tab delim.

Get the first name space last name, employee birthday Year/Month. sort by employee birthday only. if two birthdays are same then no need to sort by name.

Ex: Meghal Gandhi     11/19


pySpark:

        customers  = sc.textFile("/user/root/exam/question_6/customers")

customerDF = customers.map(lambda x: x.split("\t")).map(lambda x: (x[1], x[2], x[7])).toDF(["fname","lname", “dob”])


customerDF.registerTempTable('customers')


res = sqlContext.sql("select concat(fname, ' ',lname) as FullName, substring(dob,1,5) as Birthdate from customers order by Birthdate")#Keep space in between


res.rdd.map(lambda x: "\t".join(map(str,x))).saveAsTextFile("/user/root/question_9/Output")


In Scala:

        val customers  = sc.textFile("/user/root/exam/question_6/customers")

        val customerDF = customers.map(x => x.split(",")).map(x => (x(1),x(2),x(7) )).toDF("fname","lname", “dob”)


customerDF.registerTempTable('customers')


val res = sqlContext.sql("select concat(fname, ' ',lname) as FullName, substring(dob,1,5) as Birthdate from customers order by Birthdate")  #Keep space in between


res.rdd.map(x => x.mkString(“\t”)).saveAsTextFile("/user/root/question_9/Output")


Note : If they asked to sort by employee anniversary use hire date not dob.
