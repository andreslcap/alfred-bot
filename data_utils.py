import numpy as np
import logging

class DataUtils:

    def obtainMax(self, array, old_max):
        new_max = np.max(array)
        if old_max==0: return new_max
        if new_max>old_max:
            return new_max;
        else:
            return old_max

    def obtainMin(self, array, old_min):
        new_min = np.min(array)
        if old_min==0: 
            return new_min

        if new_min<old_min:
            return new_min
        else:
            return old_min

    def sumIfInRange(self, base_range, min_exclusive, max_inclusive):
    
        final_sum=0

        for element in base_range:
            price = element['current_value_price']
            qty = element['current_value_qty']
            if price>=min_exclusive and price<max_inclusive:
                #If the element had an old value, then rest that one because is now gone, and delete it so it's not substracted again
                if 'old_value_qty' in element and element['old_value_qty']:
                    final_sum=final_sum+qty-element['old_value_qty']
                else:
                    final_sum=final_sum+qty

        return final_sum