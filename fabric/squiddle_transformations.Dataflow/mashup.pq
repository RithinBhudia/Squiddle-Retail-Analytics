[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared #"squiddle_sales csv" = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "001fa1d1-a105-4ee8-89e0-91dcc154c649"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "137e9ddd-3ecb-48c9-b448-a543de46bcbc"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Files", ItemKind = "Folder"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "bronze"]}[Content],
  #"Navigation 4" = #"Navigation 3"{[Name = "squiddle_sales.csv"]}[Content],
  #"Imported CSV" = Csv.Document(#"Navigation 4", [Delimiter = ",", Columns = 10, QuoteStyle = QuoteStyle.None]),
  #"Promoted headers" = Table.PromoteHeaders(#"Imported CSV", [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"ProductKey", Int64.Type}, {"ProductSubcategoryKey", Int64.Type}, {"ProductSKU", type text}, {"ModelName", type text}, {"ProductColor", type text}, {"ProductSize", Int64.Type}, {"ProductCost", type number}, {"ProductPrice", type number}, {"OrderDateKey", type date}, {"Quantity", Int64.Type}}),
  #"Sorted rows" = Table.Sort(#"Changed column type", {{"ProductSubcategoryKey", Order.Ascending}})
in
  #"Sorted rows";
