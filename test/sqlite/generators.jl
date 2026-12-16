# Tests for the exported generator functions in src/generators.jl.
# GenerateCohorts and GenerateStudyPopulation are not exported and are
# left untested here, pending the review/deprecation decision in #17.

@testset "GenerateDatabaseDetails Tests" begin
    # Returns nothing and sets the dialect/schema globals used by the
    # other generator and getter functions. Restore the SQLite details
    # the rest of the test suite relies on afterwards.
    try
        @test isnothing(GenerateDatabaseDetails(:sqlite, "main"))
        @test OMOPCDMCohortCreator.dialect == :sqlite
        @test OMOPCDMCohortCreator.schema == "main"

        @test isnothing(GenerateDatabaseDetails(:sqlite, "other_schema"))
        @test OMOPCDMCohortCreator.schema == "other_schema"
    finally
        GenerateDatabaseDetails(:sqlite, "main")
    end
end

@testset "GenerateTables Tests" begin
    # A small in-memory database, so these tests do not depend on the
    # Eunomia sample data. `inplace=false` keeps the Eunomia table
    # globals used by the other tests untouched.
    gen_conn = SQLite.DB()
    DBInterface.execute(gen_conn, "CREATE TABLE person (person_id INTEGER, gender_concept_id INTEGER)")
    DBInterface.execute(gen_conn, "CREATE TABLE location (location_id INTEGER, state TEXT)")
    DBInterface.execute(gen_conn, "INSERT INTO person VALUES (1, 8532), (2, 8507)")

    # Exported tables come back as a Dict of FunSQL SQLTable values,
    # keyed by the lowercase table name.
    tables = GenerateTables(gen_conn; inplace=false, exported=true)
    @test tables isa Dict
    @test sort(collect(keys(tables))) == [:location, :person]
    @test tables[:person] isa OMOPCDMCohortCreator.SQLTable
    @test tables[:location] isa OMOPCDMCohortCreator.SQLTable

    # With nothing exported, the connection itself is returned.
    @test GenerateTables(gen_conn; inplace=false, exported=false) === gen_conn

    # The default (`inplace=true`) defines the tables as globals in the
    # OMOPCDMCohortCreator module and returns the connection. Restore
    # the Eunomia tables afterwards so later testsets see them again.
    try
        @test GenerateTables(gen_conn) === gen_conn
        # `invokelatest` because these globals may have just been
        # defined by the call above (world-age).
        @test Base.invokelatest(getproperty, OMOPCDMCohortCreator, :person) isa
              OMOPCDMCohortCreator.SQLTable
        @test Base.invokelatest(getproperty, OMOPCDMCohortCreator, :location) isa
              OMOPCDMCohortCreator.SQLTable
    finally
        if @isdefined(sqlite_conn)
            GenerateTables(sqlite_conn)
        end
    end
end

@testset "GenerateGroupCounts Tests" begin
    # Counts are grouped by every feature column, and `person_id` is
    # removed from the result.
    data = DataFrame(
        person_id=[1, 2, 3, 4],
        gender=["F", "F", "M", "F"],
    )
    counts = sort(GenerateGroupCounts(data), :gender)
    @test counts == DataFrame(gender=["F", "M"], count=[3, 1])
    @test :person_id ∉ propertynames(counts)

    # Multiple feature columns group by their combination.
    data = DataFrame(
        person_id=[1, 2, 3, 4, 5],
        gender=["F", "F", "M", "F", "M"],
        state=["CA", "CA", "CA", "NY", "NY"],
    )
    counts = sort(GenerateGroupCounts(data), [:gender, :state])
    @test counts == DataFrame(
        gender=["F", "F", "M", "M"],
        state=["CA", "NY", "CA", "NY"],
        count=[2, 1, 1, 1],
    )
    @test sum(counts.count) == nrow(data)
end
