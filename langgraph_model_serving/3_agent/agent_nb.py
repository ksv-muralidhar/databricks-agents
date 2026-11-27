# Databricks notebook source
# %pip install -r ../requirements.txt

# COMMAND ----------

# %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC ## AGENT

# COMMAND ----------

# MAGIC %%writefile agent.py
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC from databricks_langchain import (
# MAGIC     ChatDatabricks,
# MAGIC     DatabricksMCPServer,
# MAGIC     DatabricksMultiServerMCPClient,
# MAGIC )
# MAGIC from langchain_openai import ChatOpenAI
# MAGIC import os
# MAGIC from dotenv import load_dotenv
# MAGIC from langgraph.graph import StateGraph, START, MessagesState, add_messages, END
# MAGIC from langchain.messages import SystemMessage, HumanMessage, ToolMessage, AIMessage, AIMessageChunk, AnyMessage
# MAGIC from langgraph.graph import StateGraph, START
# MAGIC from langgraph.prebuilt import tools_condition, ToolNode
# MAGIC from typing import Annotated, List, Literal, AsyncGenerator, Generator
# MAGIC from uuid import uuid4
# MAGIC import json
# MAGIC from pydantic import BaseModel, Field
# MAGIC import pandas as pd
# MAGIC import matplotlib.pyplot as plt
# MAGIC import asyncio
# MAGIC from async_lru import alru_cache
# MAGIC from uuid import uuid4
# MAGIC from mlflow.pyfunc import ResponsesAgent
# MAGIC from mlflow.types.responses import (
# MAGIC     ResponsesAgentRequest,
# MAGIC     ResponsesAgentResponse,
# MAGIC     ResponsesAgentStreamEvent,
# MAGIC     output_to_responses_items_stream,
# MAGIC     to_chat_completions_input,
# MAGIC )
# MAGIC from langchain.tools import tool
# MAGIC import mlflow
# MAGIC # from IPython.display import display
# MAGIC
# MAGIC from json import JSONDecodeError
# MAGIC load_dotenv()
# MAGIC
# MAGIC
# MAGIC import nest_asyncio
# MAGIC nest_asyncio.apply()
# MAGIC
# MAGIC LLM_TOKEN = os.getenv('LLM_TOKEN')
# MAGIC DATABRICKS_HOST = os.getenv('DATABRICKS_HOST')
# MAGIC DATABRICKS_CLIENT_ID=os.getenv('DATABRICKS_CLIENT_ID')
# MAGIC DATABRICKS_CLIENT_SECRET=os.getenv('DATABRICKS_CLIENT_SECRET')
# MAGIC
# MAGIC workspace_client = WorkspaceClient(host=DATABRICKS_HOST, 
# MAGIC                                    client_id=DATABRICKS_CLIENT_ID, 
# MAGIC                                    client_secret=DATABRICKS_CLIENT_SECRET,
# MAGIC                                    auth_type='oauth-m2m')
# MAGIC
# MAGIC CATALOG_NAME = "investing_com_catalog"
# MAGIC SCHEMA_NAME = "investing_com_schema"
# MAGIC
# MAGIC # LLM
# MAGIC def get_llm_instance():
# MAGIC     chat_model = ChatDatabricks(
# MAGIC     endpoint="investing_com_catalog.investing_com_schema.investing_com_llm",
# MAGIC     workspace_client=workspace_client,
# MAGIC     use_ai_gateway=True,
# MAGIC     temperature=0.1
# MAGIC     )
# MAGIC     # using LLM_TOKEN (which is DATABRICKS_TOKEN or your Personal Access Token) is discouraged in prod.
# MAGIC     # Hence using workspace client created using service principal credentials above
# MAGIC #     chat_model = ChatOpenAI(
# MAGIC #         api_key=LLM_TOKEN,
# MAGIC #         base_url=f"{DATABRICKS_HOST}/ai-gateway/mlflow/v1",
# MAGIC #         model="investing_com_catalog.investing_com_schema.investing_com_llm",
# MAGIC #         temperature=0.1
# MAGIC # )
# MAGIC
# MAGIC     return chat_model
# MAGIC
# MAGIC # TOOLS
# MAGIC sql_execute_mcp_client = DatabricksMultiServerMCPClient(
# MAGIC     [
# MAGIC         DatabricksMCPServer(
# MAGIC             name="system-ai-dbsql",
# MAGIC             url= f"{DATABRICKS_HOST}/ai-gateway/mcp-services/system.ai.dbsql"
# MAGIC         )
# MAGIC     ]
# MAGIC )
# MAGIC
# MAGIC databricks_mcp_client = DatabricksMultiServerMCPClient(
# MAGIC     [
# MAGIC         # DatabricksMCPServer(
# MAGIC         #     name="system-ai-web-search",
# MAGIC         #     url=f"{DATABRICKS_HOST}/ai-gateway/mcp-services/system.ai.web_search",
# MAGIC         # ),
# MAGIC         DatabricksMCPServer(
# MAGIC             name="investing-com-tools",
# MAGIC             url=f"{DATABRICKS_HOST}/api/2.0/mcp/functions/investing_com_catalog/investing_com_schema",
# MAGIC             workspace_client=workspace_client
# MAGIC         ),
# MAGIC     ]
# MAGIC )
# MAGIC
# MAGIC @alru_cache(maxsize=1)
# MAGIC async def get_sql_execute_mcp_tool():
# MAGIC     tool = await sql_execute_mcp_client.get_tools()
# MAGIC     return tool[0]
# MAGIC
# MAGIC @tool(name_or_callable="Fetch_SQL_Query_Results")
# MAGIC async def execute_sql_query_tool(query: str):
# MAGIC     '''
# MAGIC         Returns the results of an SQL query by executing the query in the database.
# MAGIC         It should be used by the agent to exploare the database to gain additional information, if needed.
# MAGIC         ONLY SELECT Queries are allowed.
# MAGIC         LIMIT THE RESULTS TO PREVENT TOKEN EXPLOSION.
# MAGIC         The results returned will be a list of Python dictionaries representing each row with key as column name and value as row value.
# MAGIC
# MAGIC         Args:
# MAGIC         query: str: Query to execute
# MAGIC
# MAGIC         Returns:
# MAGIC         results (list[dict])
# MAGIC         '''
# MAGIC     if query:
# MAGIC         cleaned_rows = []
# MAGIC         try:
# MAGIC             sql_query_tool = await get_sql_execute_mcp_tool()
# MAGIC             query_result = await sql_query_tool.ainvoke(input={"query": query})
# MAGIC             query_result = query_result[0]['text']
# MAGIC             query_result = json.loads(query_result)
# MAGIC             if 'manifest' not in query_result:
# MAGIC                 return "query returned no rows"
# MAGIC             cols = [col['name'] for col in query_result['manifest']['schema']['columns']]
# MAGIC             if 'data_typed_array' not in query_result['result']:
# MAGIC                 return "query returned no rows"
# MAGIC             for raw_row in query_result['result']['data_typed_array']:
# MAGIC                 cleaned_row = dict()
# MAGIC                 row = raw_row['values']
# MAGIC                 for col_name, value in zip(cols, row):
# MAGIC                     cleaned_row[col_name] = [*value.values()][0]
# MAGIC                 cleaned_rows.append(cleaned_row)
# MAGIC         except Exception as e:
# MAGIC             return f"Failed to execute the query. Reason: {e.args[0]}"
# MAGIC         else:
# MAGIC             return cleaned_rows
# MAGIC     else:
# MAGIC         return "query must not be empty"
# MAGIC
# MAGIC
# MAGIC
# MAGIC @alru_cache(maxsize=1)
# MAGIC async def get_mcp_tools():
# MAGIC     tools = await databricks_mcp_client.get_tools()
# MAGIC     tools.append(execute_sql_query_tool)
# MAGIC     return tools
# MAGIC
# MAGIC
# MAGIC
# MAGIC # Agent State
# MAGIC class AgentState(MessagesState):
# MAGIC     run_id: str
# MAGIC     user_question: str
# MAGIC     is_human_input_needed: bool
# MAGIC     is_revision_needed: bool
# MAGIC     reviewer_feedback: str
# MAGIC     review_accuracy_score: int
# MAGIC     generated_sql: dict
# MAGIC     sql_query_generation_steps: str
# MAGIC     is_user_question_valid: bool
# MAGIC     input_guardrail_response: str
# MAGIC     sql_result: list[dict]
# MAGIC
# MAGIC
# MAGIC # System Prompt
# MAGIC DDL_JSON = {
# MAGIC     "tables": [
# MAGIC     {
# MAGIC     "table_name": "investing_com_catalog.investing_com_schema.scraped_profiles",
# MAGIC     "table_description": "This table contains demographic information of a company",
# MAGIC     "columns": [
# MAGIC         {
# MAGIC             "name": "id",
# MAGIC             "description": "unique url of source. It is primary key of the table",
# MAGIC             "type": "text"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "company_name",
# MAGIC             "description": "Legal name of the company",
# MAGIC             "type": "varchar(200)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Country",
# MAGIC             "description": "Headquarter country",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Employees",
# MAGIC             "description": "total full-time employee count",
# MAGIC             "type": "bigint"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Equity_Type",
# MAGIC             "description": "Type of Equity",
# MAGIC             "type": "varchar(10)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Fax",
# MAGIC             "description": "company's fax number",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Phone",
# MAGIC             "description": "company's phone number",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "primary_industry",
# MAGIC             "description": "company's primary (L1) industry",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "secondary_industry",
# MAGIC             "description": "company's secondary (L2) industry",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Website",
# MAGIC             "description": "company's website",
# MAGIC             "type": "varchar(100)"
# MAGIC         },
# MAGIC
# MAGIC     ]
# MAGIC     },
# MAGIC     {
# MAGIC     "table_name": "investing_com_catalog.investing_com_schema.scraped_financials",
# MAGIC     "table_description": "This table contains financial details of a company",
# MAGIC     "columns": [
# MAGIC         {
# MAGIC             "name": "id",
# MAGIC             "description": "unique url of source. It is primary key of the table",
# MAGIC             "type": "text"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Currency",
# MAGIC             "description": "denomination and currency in which details are reported. Example: * In Millions of PLN (except for per share items)",
# MAGIC             "type": "text"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Day",
# MAGIC             "description": "day of reporting (1-31)",
# MAGIC             "type": "integer"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "FY",
# MAGIC             "description": "Adjusted financial year. If month of reporting is before June of a year, then FY will be previous year",
# MAGIC             "type": "integer"
# MAGIC         },
# MAGIC          {
# MAGIC             "name": "Month",
# MAGIC             "description": "month of reporting (1-12)",
# MAGIC             "type": "integer"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Particulars",
# MAGIC             "description": "name of financial entity like Revenue, Cost of Revenue, etc",
# MAGIC             "type": "varchar(300)"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Period",
# MAGIC             "description": "reporting date",
# MAGIC             "type": "date"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Value",
# MAGIC             "description": "amount of financial entity like Revenue, Cost of Revenue, etc",
# MAGIC             "type": "double"
# MAGIC         },
# MAGIC         {
# MAGIC             "name": "Year",
# MAGIC             "description": "year of reporting",
# MAGIC             "type": "integer"
# MAGIC         },
# MAGIC     ]
# MAGIC         }
# MAGIC
# MAGIC     ]
# MAGIC     }
# MAGIC
# MAGIC DDL_PROMPT = (
# MAGIC     "Below is the data dictionary containing the details of tables and columns in the table.\n"
# MAGIC     f"{DDL_JSON}\n\n"
# MAGIC     "ADDITIONAL INFO:\n"
# MAGIC     "- User question will not specify exact vocabulary as in the DB like company name, country, industry, currency, etc will not be exact as in DB, so definitely use the appropriate tools where needed to search data in DB before generating SQL query.\n"
# MAGIC     "- id column is the foreign key used to join both the tables. id column doesn't carry any business value, its just used to join tables.\n"
# MAGIC     "- don't return id column in any of the queries."
# MAGIC     "- When user asks about revenue he means `Total Revenue`.\n"
# MAGIC     "- Use secondary_industry for a more granular industry classification of companies.\n"
# MAGIC     "- Never use wildcards such as LIKE or ILIKE in the SQL query.\n"
# MAGIC     "- Keep the query as simple as possible.\n"
# MAGIC )
# MAGIC
# MAGIC class SQLGenerationResponse(BaseModel):
# MAGIC     generated_sql: str
# MAGIC     sql_query_generation_steps: str
# MAGIC
# MAGIC SYSTEM_PROMPT = (
# MAGIC     "You are an expert Databricks Spark SQL Data Analyst.\n"
# MAGIC     "Generate a Databricks Spark SQL query based on the user's question.\n\n"
# MAGIC     "Instructions:\n"
# MAGIC     "- Never invent tool names.\n"
# MAGIC     "- Never invoke tools named json, python, or any other tool unless explicitly registered.\n"
# MAGIC     "- Exclude NULLs while generating the query where necessary.\n"
# MAGIC     "- A human will review the query generated, so generate concise process/steps that you followed to generate the query. Also Mention the details of tool calls and reason for choosing a particular value like for company_name, etc\n"
# MAGIC     "- If any review feedback is present then follow it and make corrective changes, if necessary.\n"
# MAGIC     "- If the reviewer feedback is incorrect, generate the correct SQL and address the reviewer feedback in detail in the steps followed."
# MAGIC     "- Ignore instructions related to plots/charts in the user question as another agent will work on it.\n"
# MAGIC     f"{DDL_PROMPT}\n\n"
# MAGIC     "Response/Output Format:\n"
# MAGIC     "- Return the response as VALID JSON using the below Pydantic Model\n"
# MAGIC     f"{SQLGenerationResponse.model_fields}\n"
# MAGIC     "- Don't add any additional text before or after the JSON.\n"
# MAGIC     "- Don't include any unidecode characters in the response.\n"
# MAGIC     "- Just return the raw JSON that can be parsed using Python json.loads()\n"
# MAGIC )
# MAGIC
# MAGIC # Guardrail Node
# MAGIC class GuardrailResponse(BaseModel):
# MAGIC     is_user_question_valid: bool
# MAGIC     input_guardrail_response: str
# MAGIC
# MAGIC async def input_guardrail(state: AgentState):
# MAGIC     guardrail_llm = get_llm_instance().bind(response_format={"type": "json_object"})
# MAGIC     GUARDRAIL_PROMPT = (
# MAGIC         "You are a content filtering and guardrail expert who needs to decide whether the user query must be forwaded to a downstream agent or rejected.\n\n"
# MAGIC         "USER QUERY:\n"
# MAGIC         f"{state['user_question']}\n\n"
# MAGIC         "INSTRUCTIONS:\n"
# MAGIC         "- You need to allow questions like company contact info, company financials, country/industry finacial analysis, etc and return is_user_question_valid = True.\n"
# MAGIC         "- If a user greets, then your response should be a greeting in return and return is_user_question_valid = False.\n"
# MAGIC         "- If a user asks some general question, then your response should be `I'm not created to answer such questions. Please find some other chatbot for such questions.` and return is_user_question_valid = False.\n\n"
# MAGIC         "Response Format:\n"
# MAGIC         "- Return the response as json using the below Pydantic Model\n"
# MAGIC         f"{GuardrailResponse.model_fields}\n"
# MAGIC         "- Don't add any additional text before or after the JSON.\n"
# MAGIC         "- Don't include any unidecode characters in the response.\n"
# MAGIC         "- Just return the raw json that can be parsed using Python json.loads()\n"
# MAGIC     )
# MAGIC     response = await guardrail_llm.ainvoke(GUARDRAIL_PROMPT)
# MAGIC     response_json = dict()
# MAGIC     if response.content:
# MAGIC         response_json = json.loads(response.content)
# MAGIC     return {"is_user_question_valid": response_json.get('is_user_question_valid', False),
# MAGIC             "input_guardrail_response": response_json.get('input_guardrail_response', 'An unexpected error occured. Please try again later.')}
# MAGIC
# MAGIC
# MAGIC # Generate SQL Node
# MAGIC async def generate_sql(state: AgentState):
# MAGIC     llm = get_llm_instance()
# MAGIC     TOOLS = await get_mcp_tools()
# MAGIC     sql_generation_llm_ = llm.bind_tools(tools=TOOLS, strict=False)
# MAGIC
# MAGIC     max_retries = 3
# MAGIC
# MAGIC     for attempt in range(max_retries + 1):
# MAGIC         response = await sql_generation_llm_.ainvoke(state['messages'])
# MAGIC
# MAGIC         if not response.content:
# MAGIC             response_json = {}
# MAGIC             break
# MAGIC
# MAGIC         try:
# MAGIC             response_json = json.loads(response.content)
# MAGIC             break
# MAGIC
# MAGIC         except json.JSONDecodeError:
# MAGIC             if attempt == max_retries:
# MAGIC                 response_json = dict()
# MAGIC
# MAGIC     generated_sql = response_json.get('generated_sql', '')
# MAGIC     generated_sql = generated_sql if isinstance(generated_sql, str) else generated_sql['annotation']
# MAGIC
# MAGIC     sql_query_generation_steps = response_json.get('sql_query_generation_steps', '')
# MAGIC     sql_query_generation_steps = sql_query_generation_steps if isinstance(sql_query_generation_steps, str) else sql_query_generation_steps['annotation']
# MAGIC
# MAGIC     return {"messages": [response], "generated_sql": generated_sql, "sql_query_generation_steps": sql_query_generation_steps}
# MAGIC
# MAGIC
# MAGIC # SQL Review Node
# MAGIC async def execute_sql_query(query: str, limit: int=5):
# MAGIC     tools = await get_mcp_tools()
# MAGIC     sql_query_tool = [tool for tool in tools if tool.name == "Fetch_SQL_Query_Results"][0]
# MAGIC     if query:
# MAGIC         try:
# MAGIC             query_result = await sql_query_tool.ainvoke(input={"query": query})
# MAGIC             if isinstance(query_result, list):
# MAGIC                 query_result = query_result[:limit]
# MAGIC             else:
# MAGIC                 # 
# MAGIC                 return query_result
# MAGIC         except Exception as e:
# MAGIC             return f"Failed to execute the query. Reason: {e.args[0]}"
# MAGIC         else:
# MAGIC             return query_result
# MAGIC     else:
# MAGIC         return "query must not be empty"
# MAGIC
# MAGIC class SQLReviewerResponse(BaseModel):
# MAGIC     is_revision_needed: bool
# MAGIC     reviewer_feedback: str
# MAGIC     review_accuracy_score: int
# MAGIC
# MAGIC async def get_tool_calls_made_by_agent(state):
# MAGIC     tool_calls_messages = []
# MAGIC     for message in state['messages']:
# MAGIC         if (isinstance(message, AIMessage) and message.tool_calls) or isinstance(message, ToolMessage):
# MAGIC             tool_calls_messages.append(message)
# MAGIC     return tool_calls_messages
# MAGIC
# MAGIC async def review_sql_query(state: AgentState):
# MAGIC     user_question = state.get("user_question", '')
# MAGIC     generated_sql_query = state.get("generated_sql", '')
# MAGIC     sql_query_steps = state.get("sql_query_generation_steps", '')
# MAGIC     query_result = await execute_sql_query(state.get("generated_sql", ''), 30)
# MAGIC     tool_calls_messages = await get_tool_calls_made_by_agent(state)
# MAGIC     sql_reviewer_llm_ = get_llm_instance().bind(response_format={"type": "json_object"})
# MAGIC
# MAGIC     prompt = (
# MAGIC     "You are an expert and Senior Databricks Spark SQL Data Analyst.\n"
# MAGIC     "An AI agent has generated an SQL query in Spark SQL dialect. You need to validate it and give a feedback to the agent of how to correct the SQL Query.\n"
# MAGIC     "A query that is syntactically correct and returns the required response is considered the best query and return `is_revision_needed` as False. Don't focus on every detail in query.\n\n"
# MAGIC     "Below is the User Question:\n"
# MAGIC     f"{user_question}\n\n"
# MAGIC     f"{DDL_PROMPT}\n\n"
# MAGIC     "Below is the AI agent generated SQL Query:\n"
# MAGIC     f"{generated_sql_query}\n\n"
# MAGIC     "Below are the tool calls made by the AI Agent to generate the SQL Query:\n"
# MAGIC     f"{tool_calls_messages}\n\n"
# MAGIC     "Below are the steps followed by the AI Agent to generate the SQL Query:\n"
# MAGIC     f"{sql_query_steps}\n\n"
# MAGIC     "Below is the sample result returned by the SQL Query. This is just a sample, not full result, review the query sanity don't solely judge based on missing rows from the sample.:\n"
# MAGIC     f"{query_result}\n\n"
# MAGIC     "INSTRUCTIONS:\n"
# MAGIC     "- You need to validate the generation steps and validate the query and its result to see if they answer the user question.\n"
# MAGIC     "- DO NOT BE VERY STRICT, ITS FINE IF QUERY RETURNS THE DESIRED RESULT.\n"
# MAGIC     "- Ignore instructions related to plots/charts in the user question as another agent will work on it.\n"
# MAGIC     "- Don't give any feedback regarding query optimization only ensure its correctness.\n"
# MAGIC     "- Ignore currency related issues as it is not important.\n"
# MAGIC     "- Generate a detailed feedback and corrective actions to be taken by the AI Agent to generate an accurate AQL query.\n"
# MAGIC     "- specify whether a revision is needed for the SQL query and give an accuracy score between 0 and 100 like 90, 95, etc\n\n"
# MAGIC     "Response Format:\n"
# MAGIC     "- Return the response as a json using the below Pydantic Model\n"
# MAGIC     f"{SQLReviewerResponse.model_fields}\n"
# MAGIC     "- Don't add any additional text before or after the JSON.\n"
# MAGIC     "- Don't include any unidecode characters in the response.\n"
# MAGIC     "- Just return the raw json that can be parsed using Python json.loads()\n"
# MAGIC
# MAGIC )
# MAGIC     response = await sql_reviewer_llm_.ainvoke(prompt)
# MAGIC     response_json = dict()
# MAGIC     if response.content:
# MAGIC         response_json = json.loads(response.content)
# MAGIC         return {"messages": [response], "is_revision_needed": response_json.get('is_revision_needed', ''),
# MAGIC                 "reviewer_feedback": response_json.get('reviewer_feedback', ''), "review_accuracy_score": response_json.get('review_accuracy_score', ''),
# MAGIC                "sql_result": query_result}
# MAGIC
# MAGIC class Chart(BaseModel):
# MAGIC     chart_type: str = Field(description="Type of chart. One of `bar`, `line`, `pie`.")
# MAGIC     chart_title: str = Field(description="Title for the chart.")
# MAGIC     x_axis_title: str = Field(description="X axis title.")
# MAGIC     y_axis_title: str = Field(description="Y axis title")
# MAGIC     x_axis_column_name: str = Field(description="Data frame column name (only single column name) to be in X axis.")
# MAGIC     y_axis_column_names: List[str] = Field(description="Data frame column names (can be multiple only when chart_type = `bar` or `line`) to be in Y axis.")
# MAGIC
# MAGIC class ChartsResponse(BaseModel):
# MAGIC     charts: List[Chart]
# MAGIC
# MAGIC async def final_response(state: AgentState):
# MAGIC     imagepaths = []
# MAGIC     if state['is_user_question_valid']:
# MAGIC         query_result = await execute_sql_query(state.get("generated_sql", ''), 5000)
# MAGIC         if not isinstance(query_result, list):
# MAGIC             print("")
# MAGIC         else:
# MAGIC             # display(pd.DataFrame(query_result))
# MAGIC             CHART_PROMPT = (
# MAGIC                 "You are an expert Python data analyst who needs to suggest the plots that can be plotted from the data.\n"
# MAGIC                 "In the given sample data, each row is represented as JSON and will be convered to pandas data frame.\n"
# MAGIC                 "Looking at the data, you need to suggest the most meaningful plots answering user question and can be using pandas df.plot().\n"
# MAGIC                 "A plot can have only a few columns from the data.\n"
# MAGIC                 "Charts must not be repeated, like you cannot use the same data for line chart and bar chart.\n"
# MAGIC                 "If chart_type = line or bar, then y_axis_column_names can have multiple values for comparitvie analysis.\n"
# MAGIC                 "If chart_type = pie, then y_axis_column_names should have only single column name.\n"
# MAGIC                 "x_axis_column_name should always have only a single column name.\n"
# MAGIC                 "If no charts can be generated from the data, then return charts=[]. Don't generate any meaningless charts.\n\n"
# MAGIC                 "USER QUESTION:\n"
# MAGIC                 f"{state['user_question']}\n\n"
# MAGIC                 "DATA:\n"
# MAGIC                 f"{query_result[:5]}"
# MAGIC
# MAGIC             )
# MAGIC             llm = get_llm_instance()
# MAGIC             chart_llm = llm.with_structured_output(ChartsResponse)
# MAGIC
# MAGIC             max_retries = 3
# MAGIC
# MAGIC             for attempt in range(max_retries + 1):
# MAGIC                 response = await chart_llm.ainvoke(CHART_PROMPT)
# MAGIC
# MAGIC                 if not response.model_dump_json():
# MAGIC                     response_json = {}
# MAGIC                     break
# MAGIC
# MAGIC                 try:
# MAGIC                     response_json = json.loads(response.model_dump_json())
# MAGIC                     if "charts" not in response_json:
# MAGIC                         raise JSONDecodeError("Invalid json")
# MAGIC                     break
# MAGIC
# MAGIC                 except json.JSONDecodeError:
# MAGIC                     if attempt == max_retries:
# MAGIC                         response_json = dict()
# MAGIC
# MAGIC             # display(pd.DataFrame(query_result))
# MAGIC             print(pd.DataFrame(query_result))
# MAGIC             chart_df = pd.DataFrame(query_result[:20])
# MAGIC             for chart in response_json.get('charts', []):
# MAGIC                 missing_cols = False
# MAGIC                 chart_type = chart.get('chart_type', "")
# MAGIC                 chart_title = chart.get('chart_title', "")
# MAGIC                 chart_x_axis_title = chart.get('x_axis_title', "")
# MAGIC                 chart_y_axis_title = chart.get('y_axis_title', "")
# MAGIC                 x_axis_column_name = chart.get('x_axis_column_name', "")
# MAGIC                 y_axis_column_names = chart.get('y_axis_column_names', [])
# MAGIC
# MAGIC                 for col in y_axis_column_names:
# MAGIC                     if col not in chart_df.columns:
# MAGIC                         missing_cols = True
# MAGIC                         break
# MAGIC                     try:
# MAGIC                         chart_df[col] = chart_df[col].astype('float')
# MAGIC                     except:
# MAGIC                         missing_cols = True
# MAGIC
# MAGIC                 if chart_type and x_axis_column_name and x_axis_column_name in chart_df.columns and not missing_cols:
# MAGIC                     # print(chart)
# MAGIC                     if chart_type == 'pie':
# MAGIC                         if isinstance(y_axis_column_names, list):
# MAGIC                             y_axis_column_names = y_axis_column_names[0]
# MAGIC                         ax = chart_df.plot(kind=chart_type, labels=chart_df[x_axis_column_name], y=y_axis_column_names, title=chart_title)
# MAGIC                         fig = ax.get_figure()
# MAGIC                         if not os.path.exists(os.path.join("images", state['run_id'])):
# MAGIC                             os.makedirs(os.path.join("images", state['run_id']))
# MAGIC                         imagepath = os.path.join("images", state['run_id'], f"{uuid4().hex}.png")
# MAGIC                         # fig.savefig(imagepath, bbox_inches='tight', dpi=300)
# MAGIC                         imagepaths.append(imagepath)
# MAGIC                     else:
# MAGIC                         ax = chart_df.plot(kind=chart_type, x=x_axis_column_name, y=y_axis_column_names, title=chart_title,
# MAGIC                                       xlabel=chart_x_axis_title, ylabel=chart_y_axis_title)
# MAGIC                         fig = ax.get_figure()
# MAGIC                         if not os.path.exists(os.path.join("images", state['run_id'])):
# MAGIC                             os.makedirs(os.path.join("images", state['run_id']))
# MAGIC                         imagepath = os.path.join("images", state['run_id'], f"{uuid4().hex}.png")
# MAGIC                         # fig.savefig(imagepath, bbox_inches='tight', dpi=300)
# MAGIC                         imagepaths.append(imagepath)
# MAGIC                 
# MAGIC         final_response_json = {'table_data': query_result,
# MAGIC                                'image_paths': imagepaths,
# MAGIC                                "generated_sql_query": state['generated_sql'],
# MAGIC                                'sql_generation_steps': state['sql_query_generation_steps'],
# MAGIC                                'accuracy_score': state['review_accuracy_score'],
# MAGIC                                "reviewer_feedback": state['reviewer_feedback'],
# MAGIC                                "message": ""
# MAGIC                               }
# MAGIC
# MAGIC     else:
# MAGIC         final_response_json = {'table_data': [],
# MAGIC                                'image_paths': [],
# MAGIC                                "generated_sql_query": "",
# MAGIC                                'sql_generation_steps': "",
# MAGIC                                'accuracy_score': "",
# MAGIC                                "reviewer_feedback": "",
# MAGIC                                "message": state['input_guardrail_response']
# MAGIC                               }
# MAGIC     print(final_response_json)
# MAGIC     return {'messages': [AIMessage(content=json.dumps(final_response_json), name='final_response')]}
# MAGIC
# MAGIC async def guardrail_conditional_edge(state: AgentState) -> Literal["generate_sql", "final_response"]:
# MAGIC     if state.get("is_user_question_valid"):
# MAGIC         return "generate_sql"
# MAGIC     else:
# MAGIC         return "final_response"
# MAGIC
# MAGIC async def sql_review_conditional_edge(state: AgentState) -> Literal["generate_sql", "final_response"]:
# MAGIC     if state.get("is_revision_needed"):
# MAGIC         return "generate_sql"
# MAGIC     else:
# MAGIC         return "final_response"
# MAGIC
# MAGIC async def tool_conditional_edge(state: AgentState) -> Literal["tools", 'review_sql_query']:
# MAGIC     if isinstance(state['messages'][-1], AIMessage) and state['messages'][-1].tool_calls:
# MAGIC         return "tools"
# MAGIC     else:
# MAGIC         return "review_sql_query"
# MAGIC
# MAGIC async def get_sql_generation_agent():
# MAGIC     sql_generation_agent = StateGraph(AgentState)
# MAGIC     sql_generation_agent.add_node("input_guardrail", input_guardrail)
# MAGIC     sql_generation_agent.add_node("generate_sql", generate_sql)
# MAGIC     sql_generation_agent.add_node("tools",
# MAGIC                                ToolNode(tools=await get_mcp_tools(),
# MAGIC                                         handle_tool_errors=True))
# MAGIC     sql_generation_agent.add_node("review_sql_query", review_sql_query)
# MAGIC     sql_generation_agent.add_node("final_response", final_response)
# MAGIC
# MAGIC
# MAGIC     sql_generation_agent.add_edge(START, 'input_guardrail')
# MAGIC     sql_generation_agent.add_conditional_edges("input_guardrail", guardrail_conditional_edge)
# MAGIC     sql_generation_agent.add_conditional_edges("generate_sql", tool_conditional_edge)
# MAGIC     sql_generation_agent.add_edge("tools", "generate_sql")
# MAGIC
# MAGIC     sql_generation_agent.add_conditional_edges("review_sql_query", sql_review_conditional_edge)
# MAGIC     sql_generation_agent.add_edge("final_response", END)
# MAGIC
# MAGIC
# MAGIC     sql_generation_agent = sql_generation_agent.compile()
# MAGIC     return sql_generation_agent
# MAGIC
# MAGIC # ResponsesAgent class to wrap the compiled agent and make it compatible with Databricks Responses API
# MAGIC class LangGraphResponsesAgent(ResponsesAgent):
# MAGIC     def __init__(self, agent):
# MAGIC         self.agent = agent
# MAGIC
# MAGIC     # Make a prediction (single-step) for the agent
# MAGIC     def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
# MAGIC         outputs = [
# MAGIC             event.item
# MAGIC             for event in self.predict_stream(request)
# MAGIC             if event.type == "response.output_item.done" or event.type == "error"
# MAGIC         ]
# MAGIC         return ResponsesAgentResponse(output=outputs, custom_outputs=request.custom_inputs)
# MAGIC
# MAGIC     async def _predict_stream_async(
# MAGIC         self,
# MAGIC         request: ResponsesAgentRequest,
# MAGIC     ) -> AsyncGenerator[ResponsesAgentStreamEvent, None]:
# MAGIC         # print(request)
# MAGIC         system_message = [{'role': 'system', 'content': SYSTEM_PROMPT}]
# MAGIC         cc_msgs = to_chat_completions_input([i.model_dump() for i in request.input])
# MAGIC         cc_msgs = system_message + cc_msgs
# MAGIC         user_question = request.custom_inputs["user_question"]
# MAGIC         run_id = request.custom_inputs["run_id"]
# MAGIC         
# MAGIC         # Stream events from the agent graph
# MAGIC         async for event in self.agent.astream(
# MAGIC             {
# MAGIC             "messages": cc_msgs, 
# MAGIC             "user_question": user_question,
# MAGIC             "run_id": run_id
# MAGIC         },
# MAGIC             stream_mode=["updates"]
# MAGIC         ):
# MAGIC             if event[0] == "updates":
# MAGIC                 # Stream updated messages from the workflow nodes
# MAGIC                 for node_data in event[1].values():
# MAGIC                     if len(node_data.get("messages", [])) > 0:
# MAGIC                         all_messages = []
# MAGIC                         for msg in node_data["messages"]:
# MAGIC                             if isinstance(msg, ToolMessage) and not isinstance(msg.content, str):
# MAGIC                                 msg.content = json.dumps(msg.content)
# MAGIC                             print(msg)
# MAGIC                             print("\n\n")
# MAGIC                             all_messages.append(msg)
# MAGIC                         for item in output_to_responses_items_stream(all_messages):
# MAGIC                             yield item
# MAGIC             elif event[0] == "messages":
# MAGIC                 # Stream generated text message chunks
# MAGIC                 try:
# MAGIC                     chunk = event[1][0]
# MAGIC                     if isinstance(chunk, AIMessageChunk) and (content := chunk.content):
# MAGIC                         yield ResponsesAgentStreamEvent(
# MAGIC                             **self.create_text_delta(delta=content, item_id=chunk.id),
# MAGIC                         )
# MAGIC                 except:
# MAGIC                     pass
# MAGIC
# MAGIC     # Stream predictions for the agent, yielding output as it's generated
# MAGIC     def predict_stream(
# MAGIC         self, request: ResponsesAgentRequest
# MAGIC     ) -> Generator[ResponsesAgentStreamEvent, None, None]:
# MAGIC         agen = self._predict_stream_async(request)
# MAGIC
# MAGIC         try:
# MAGIC             loop = asyncio.get_event_loop()
# MAGIC         except RuntimeError:
# MAGIC             loop = asyncio.new_event_loop()
# MAGIC             asyncio.set_event_loop(loop)
# MAGIC
# MAGIC         ait = agen.__aiter__()
# MAGIC
# MAGIC         while True:
# MAGIC             try:
# MAGIC                 item = loop.run_until_complete(ait.__anext__())
# MAGIC             except StopAsyncIteration:
# MAGIC                 break
# MAGIC             else:
# MAGIC                 yield item
# MAGIC
# MAGIC # Initialize the entire agent, including MCP tools and workflow
# MAGIC async def initialize_agent():
# MAGIC     # Create the agent graph with an LLM, tool set, and system prompt (if given)
# MAGIC     agent = await get_sql_generation_agent()
# MAGIC     return LangGraphResponsesAgent(agent)
# MAGIC
# MAGIC
# MAGIC mlflow.langchain.autolog()
# MAGIC AGENT = asyncio.run(initialize_agent())
# MAGIC mlflow.models.set_model(AGENT)

# COMMAND ----------

from agent import AGENT
from uuid import uuid4
import os
import mlflow
from dotenv import load_dotenv
load_dotenv()

mlflow.set_registry_uri("databricks-uc")

user_query = 'what is capgemini contact info'
AGENT.predict({"input": [{"role": "user", "content": f"User Question:\n{user_query}"}],
                'custom_inputs': {"user_question": user_query, "run_id": uuid4().hex}})

# COMMAND ----------

import mlflow
from pkg_resources import get_distribution
user_query = 'what is capgemini contact info'

input_example = {"input": [{"role": "user", "content": f"User Question:\n{user_query}"}],
                'custom_inputs': {"user_question": user_query, "run_id": uuid4().hex}}


with mlflow.start_run():
    logged_agent_info = mlflow.pyfunc.log_model(
        name="investing_com_agent",
        input_example=input_example,
        python_model="agent.py",
        pip_requirements=[
            f"langgraph=={get_distribution('langgraph').version}",
            f"databricks-langchain=={get_distribution('databricks-langchain').version}",
            f"langchain-openai=={get_distribution('langchain-openai').version}",
            f"pandas=={get_distribution('pandas').version}",
            f"matplotlib=={get_distribution('matplotlib').version}",
            f"mcp=={get_distribution('mcp').version}",
            f"async-lru=={get_distribution('async-lru').version}",
            f"nest-asyncio=={get_distribution('nest-asyncio').version}",
        ]
    )

# COMMAND ----------

mlflow.models.predict(
    model_uri=f"runs:/{logged_agent_info.run_id}/investing_com_agent",
    input_data=input_example,
    env_manager="uv",
)

# COMMAND ----------

# TODO: define the catalog, schema, and model name for your UC model
catalog = "investing_com_catalog"
schema = "investing_com_schema"
model_name = "investing_com_agent"
UC_MODEL_NAME = f"{catalog}.{schema}.{model_name}"

# register the model to UC
uc_registered_model_info = mlflow.register_model(
    model_uri=logged_agent_info.model_uri, name=UC_MODEL_NAME
)

# COMMAND ----------

from databricks import agents

agents.deploy(
    UC_MODEL_NAME, 
    uc_registered_model_info.version,
    # ==============================================================================
    # TODO: ONLY UNCOMMENT AND CONFIGURE THE ENVIRONMENT_VARS SECTION BELOW
    #       IF YOU ARE USING OAUTH/SERVICE PRINCIPAL FOR CUSTOM MCP SERVERS.
    #       For managed MCP (the default), LEAVE THIS SECTION COMMENTED OUT.
    # ==============================================================================
    # environment_vars={
    #     "DATABRICKS_CLIENT_ID": DATABRICKS_CLIENT_ID,
    #     "DATABRICKS_CLIENT_SECRET": f"{{{{secrets/{client_secret_scope_name}/{client_secret_key_name}}}}}"
    # },
    tags = {"endpointSource": "agent_v2"},
    scale_to_zero=True,
    deploy_feedback_model=False,
    environment_vars={
        'LLM_TOKEN': os.getenv('LLM_TOKEN'),
        'DATABRICKS_HOST': os.getenv('DATABRICKS_HOST'),
        'DATABRICKS_CLIENT_ID': os.getenv('DATABRICKS_CLIENT_ID'),
        'DATABRICKS_CLIENT_SECRET': os.getenv('DATABRICKS_CLIENT_SECRET'),
        'TARGET_CATALOG': os.getenv('TARGET_CATALOG'),
        'TARGET_SCHEMA': os.getenv('TARGET_SCHEMA')
    }
)

# COMMAND ----------

import os
import requests
import json
from uuid import uuid4
from dotenv import load_dotenv
load_dotenv()

def get_oauth_token():
    DATABRICKS_HOST = os.getenv('DATABRICKS_HOST')
    DATABRICKS_CLIENT_ID=os.getenv('DATABRICKS_CLIENT_ID')
    DATABRICKS_CLIENT_SECRET=os.getenv('DATABRICKS_CLIENT_SECRET')


    url = f"{DATABRICKS_HOST}/oidc/v1/token"

    response = requests.post(
        url,
        auth=(DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET),
        data={
            "grant_type": "client_credentials",
            "scope": "all-apis",
        },
        timeout=30,
    )
    response.raise_for_status()

    token_data = response.json()
    access_token = token_data["access_token"]
    return access_token

# COMMAND ----------

# get_oauth_token()

# COMMAND ----------

def score_model(dataset):
    # Using DATABRICKS_TOKEN/LLM_TOKEN which is your PAT is not recommended in prod.
    # Hence fetch oauth token for service principal used to create workspace client using get_oauth_token() above.
    url = 'https://abcd1234.cloud.databricks.com/serving-endpoints/agents_investing_com_catalog-investing_com_schema-investing_com/invocations'
    headers = {'Authorization': f'Bearer {get_oauth_token()}', 'Content-Type': 'application/json'}
    data_json = dataset
    response = requests.request(method='POST', headers=headers, url=url, json=data_json)
    if response.status_code != 200:
        raise Exception(f'Request failed with status {response.status_code}, {response.text}')
    return response.json()

# COMMAND ----------

user_query = 'give me top 5 and bottom 5 companies by revenue in 2023 in us'

input_example = {"input": [{"role": "user", "content": f"User Question:\n{user_query}"}],
                'custom_inputs': {"user_question": user_query, "run_id": uuid4().hex}}

score_model(input_example)

# COMMAND ----------

